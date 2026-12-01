"""A minimal continual-training replica (design 2026-11-28 §1, §8).

It holds what a trainer must hold on a changing graph -- every live
out-edge and every feature row of the groups it follows -- as
"snapshot at ts + every change after ts", and is the consumer the
continual-training gate (test/cluster/m4_6b_gate_test.go) checks against
a full read of the graph.

Every edge and row carries the store timestamp it was last set or removed
at, and a change applies only when it is newer than what is held
(last-writer-wins per key; a removal is kept as a dated tombstone). That
one rule is what makes the stream's guarantees enough:

- a resumed stream re-delivers changes at or before the resume point:
  older than what they would overwrite, so they change nothing;
- a re-read (the initial snapshot, or a resync's) is dated by the
  snapshot each vertex was read at, so a change the stream had already
  delivered past that snapshot survives it, and one it delivers later
  from before the snapshot is ignored;
- the order deltas of different partitions interleave in does not
  matter: one key is in one partition at a time, and timestamps are
  global.

Digest (mirrored exactly by the gate's Go side):

- edges: SHA-256 over every live edge, sorted ascending by
  (src, dst, etype) as unsigned integers, each packed little-endian as
  src u64, dst u64, etype u16 (18 bytes, no padding);
- features[g]: SHA-256 over every live row of group g, sorted ascending
  by vid as unsigned, each packed as vid u64 little-endian followed by the
  row's bytes (its dtype's little-endian encoding, row-major).

The digest JSON is {"edges": hex, "edge_count": n, "features": {g: hex},
"feature_count": {g: n}}.

Run as a process: python -m triegraph.replica --addr A --groups emb
--vids LO:HI[,LO:HI...] --since-file F (--until-ts T | --until-file P)
--out digest.json. F is the checkpoint: the replica's state, its resume
point and its counters, rewritten atomically as the watermark moves; a
replica started on an existing F resumes from it rather than re-reading
the graph. It exits 0 once its watermark has reached T with no resync
left to redo, writing the digest and counters to --out.
"""
import argparse
import hashlib
import json
import os
import struct
import sys
import time

import numpy as np

from .deltas import ResumePoint
from .errors import SamplingError

# A re-read's fan-out: above any degree the replica will meet, so a hop
# returns every out-edge. A seed that comes back with exactly this many is
# refused rather than silently truncated.
FANOUT = 4096
REREAD_BATCH = 128


class Replica:
    """Edges and feature rows, last-writer-wins by store timestamp."""

    def __init__(self, groups=()):
        self.groups = list(groups)
        # src -> {(dst, etype): (live, ts)}
        self._adj = {}
        # group -> {vid: (row bytes or None, ts)}
        self._rows = {g: {} for g in self.groups}

    # -- applying changes ----------------------------------------------------

    def _edge(self, src, dst, etype, live, ts):
        out = self._adj.setdefault(src, {})
        cur = out.get((dst, etype))
        if cur is None or ts > cur[1]:
            out[(dst, etype)] = (live, ts)

    def _row(self, group, vid, row, ts):
        rows = self._rows.setdefault(group, {})
        cur = rows.get(vid)
        if cur is None or ts > cur[1]:
            rows[vid] = (row, ts)

    def apply(self, delta):
        """Apply one Delta's edge and feature changes at its ts. Topology,
        resync and watermark fields are the driver's business."""
        ts = delta.ts
        for edges, live in ((delta.inserted, True), (delta.deleted, False)):
            if edges is None:
                continue
            for s, d, e in zip(edges.src.tolist(), edges.dst.tolist(), edges.etype.tolist()):
                self._edge(s & 0xFFFFFFFFFFFFFFFF, d & 0xFFFFFFFFFFFFFFFF, e & 0xFFFF, live, ts)
        for group, shapes in delta.features.items():
            for fr in shapes:
                rows = fr.rows.numpy()
                for i, v in enumerate(fr.vids.tolist()):
                    self._row(group, v & 0xFFFFFFFFFFFFFFFF, rows[i].tobytes(), ts)
        for group, vids in delta.feature_deletes.items():
            for v in vids.tolist():
                self._row(group, v & 0xFFFFFFFFFFFFFFFF, None, ts)

    def load_snapshot(self, at, edges=(), rows=None):
        """Replace what is held for the vertices of `at` by a re-read.

        at maps each re-read vid to the snapshot timestamp it was read at;
        edges are the (src, dst, etype) live at those snapshots for srcs in
        at; rows maps group -> {vid: row bytes} for vids in at. An edge or
        row of a re-read vertex that the re-read did not return is removed
        as of that vertex's snapshot -- unless the replica holds a newer
        change for it."""
        rows = rows or {}
        seen = {}
        for s, d, e in edges:
            seen.setdefault(s, set()).add((d, e))
        for v, ts in at.items():
            live = seen.get(v, set())
            for (d, e) in live:
                self._edge(v, d, e, True, ts)
            for (d, e) in list(self._adj.get(v, {})):
                if (d, e) not in live:
                    self._edge(v, d, e, False, ts)
        for g in self.groups:
            got = rows.get(g, {})
            for v, ts in at.items():
                self._row(g, v, got.get(v), ts)

    # -- reading it back -------------------------------------------------------

    def edge_set(self):
        return {(s, d, e) for s, out in self._adj.items() for (d, e), (live, _) in out.items() if live}

    def row_set(self, group):
        return {v: row for v, (row, _) in self._rows.get(group, {}).items() if row is not None}

    def digest(self):
        h = hashlib.sha256()
        edges = sorted(self.edge_set())
        for s, d, e in edges:
            h.update(struct.pack("<QQH", s, d, e))
        out = {"edges": h.hexdigest(), "edge_count": len(edges), "features": {}, "feature_count": {}}
        for g in self.groups:
            rows = self.row_set(g)
            gh = hashlib.sha256()
            for v in sorted(rows):
                gh.update(struct.pack("<Q", v))
                gh.update(rows[v])
            out["features"][g] = gh.hexdigest()
            out["feature_count"][g] = len(rows)
        return out

    # -- checkpoint --------------------------------------------------------------

    def to_json(self):
        return {
            "groups": self.groups,
            "edges": [[s, d, e, live, ts] for s, out in self._adj.items() for (d, e), (live, ts) in out.items()],
            "rows": {g: [[v, None if row is None else row.hex(), ts] for v, (row, ts) in rows.items()]
                     for g, rows in self._rows.items()},
        }

    @classmethod
    def from_json(cls, obj):
        r = cls(groups=obj["groups"])
        for s, d, e, live, ts in obj["edges"]:
            r._adj.setdefault(s, {})[(d, e)] = (live, ts)
        for g, rows in obj["rows"].items():
            r._rows[g] = {v: (None if row is None else bytes.fromhex(row), ts) for v, row, ts in rows}
        return r


# -- re-reading from the graph ----------------------------------------------------


def _chunks(xs, n):
    for i in range(0, len(xs), n):
        yield xs[i:i + n]


def _sample(client, seeds, min_ts):
    """[(seed, partition, snapshot_ts)] and the edges [(src, dst, etype)] of
    one hop over every out-edge of seeds, at a snapshot >= min_ts."""
    owners, edges = [], []
    [hop] = client.sample_all(seeds, [FANOUT], ts=min_ts)
    if hop.unrouted:
        raise SamplingError(f"{hop.unrouted} of {len(seeds)} re-read vertices were not routed")
    if len(hop.snapshots) != 1 and len(seeds) > 1:
        # The seeds span partitions and a hop names only which partitions
        # served it, not which seed each served: one seed at a time says.
        for s in seeds:
            o, e = _sample(client, [s], min_ts)
            owners += o
            edges += e
        return owners, edges
    if len(hop.snapshots) != 1:
        raise SamplingError(f"re-read of {seeds}: the hop names partitions {hop.snapshots}, want one")
    [(pid, ts)] = hop.snapshots.items()
    owners = [(s, pid, ts) for s in seeds]
    degree = {}
    for s, d, e in zip(hop.src.tolist(), hop.dst.tolist(), hop.etype.tolist()):
        s, d = s & 0xFFFFFFFFFFFFFFFF, d & 0xFFFFFFFFFFFFFFFF
        degree[s] = degree.get(s, 0) + 1
        edges.append((s, d, e & 0xFFFF))
    if degree and max(degree.values()) >= FANOUT:
        raise ValueError(f"a re-read vertex has degree >= {FANOUT}; raise FANOUT")
    return owners, edges


def reread(client, vids, min_ts, groups):
    """Read vids' out-edges and feature rows at snapshots >= min_ts:
    (at, edges, rows) for Replica.load_snapshot.

    Each vertex is dated by the snapshot its partition served the hop at.
    Its feature rows must come from that same snapshot (a partition's ring
    and group files are rebuilt together); a row from another -- a refresh
    landed between the two reads -- restarts the re-read above both."""
    vids = sorted(vids)
    for _ in range(20):
        at, owner, edges = {}, {}, []
        for batch in _chunks(vids, REREAD_BATCH):
            o, e = _sample(client, batch, min_ts)
            for s, pid, ts in o:
                at[s], owner[s] = ts, (pid, ts)
            edges += e
        rows, agreed = {}, True
        for g in groups:
            got = rows.setdefault(g, {})
            for batch in _chunks(vids, 1024):
                fv, ft, origins = client.features(g, batch)
                fv, ft = fv.tolist(), ft.numpy()
                for pid, ts, start, stop in origins:
                    for i in range(start, stop):
                        v = fv[i] & 0xFFFFFFFFFFFFFFFF
                        if owner.get(v) != (pid, ts):
                            agreed = False
                            min_ts = max(min_ts, ts, owner.get(v, (0, 0))[1])
                        got[v] = ft[i].tobytes()
        # A vid with no row here is tombstoned at its vertex's snapshot by
        # load_snapshot. That converges: the rows that did come back are
        # checked to be from that same snapshot (one rebuild makes the
        # ring and the group files), so "absent" is true at that ts; a set
        # the stream delivers from after it is newer and wins, one from
        # before it is older and loses.
        if agreed:
            return at, edges, rows
    raise SamplingError("re-read: the edge and feature snapshots never agreed")


# -- the process ---------------------------------------------------------------------


def _universe(spec):
    vids = []
    for part in spec.split(","):
        lo, hi = (int(x) for x in part.split(":"))
        vids.extend(range(lo, hi))
    return vids


def _in_range(vids, rng):
    if rng is None:
        return list(vids)
    lo, hi = rng
    return [v for v in vids if v >= lo and (hi == 0 or v < hi)]


class OrderGuard:
    """Counts deltas that go back in time within one partition.

    Last-writer-wins would silently absorb a stream that delivered a
    partition's changes out of order -- the very bug the per-partition
    timestamp rule exists to prevent -- so the gate checks for it
    separately. Within one subscription a partition's content deltas must
    not decrease in ts. Equal is allowed: one commit's changes may span
    several chunks at one ts. Exempt are deltas at or below the
    subscription's since_ts (a resumed stream re-delivers those by design)
    and resyncs (the merger dates a lost donor's resync at the loss); a
    resync also restarts its partition's clock, since what follows it may
    re-send older changes.
    """

    def __init__(self):
        self.violations = []
        self.begin(0)

    def begin(self, since):
        """A new subscription from since."""
        self._since, self._last = since, {}

    def see(self, d):
        content = (d.inserted is not None or d.deleted is not None or d.features or d.feature_deletes
                   or d.topology is not None)
        if d.resync:
            # The stream may re-send the partition's older changes after a
            # resync, within this same subscription: its clock restarts.
            self._last.pop(d.partition, None)
            return
        if not content or d.ts <= self._since:
            return
        last = self._last.get(d.partition, 0)
        if d.ts < last:
            self.violations.append([d.partition, last, d.ts])
        self._last[d.partition] = max(last, d.ts)


class Driver:
    """The replica process: a Replica fed by one merged subscription,
    checkpointed to since_file."""

    def __init__(self, client, groups, universe, since_file):
        self.client, self.groups, self.universe, self.since_file = client, groups, universe, since_file
        self.stats = {"resyncs": 0, "resyncs_redone": 0, "topology": [], "deltas": 0, "starts": 0, "watermark": 0}
        self._saved_at = 0.0
        self.order = OrderGuard()

    def _retry(self, what, fn, deadline=180.0):
        end = time.monotonic() + deadline
        while True:
            try:
                return fn()
            except SamplingError as e:
                if time.monotonic() > end:
                    raise
                print(f"replica: {what}: {e!r}; retrying", file=sys.stderr, flush=True)
                time.sleep(0.2)

    def start(self):
        if os.path.exists(self.since_file):
            with open(self.since_file) as f:
                ck = json.load(f)
            self.replica = Replica.from_json(ck["replica"])
            self.resume = ResumePoint.from_state(ck["resume"])
            self.stats = ck["stats"]
            self.stats["starts"] += 1
            # A resync whose re-read the last process did not finish.
            for pid, rng, ts in self.resume.pending():
                self._resync(pid, tuple(rng) if rng else None, ts)
        else:
            self.replica = Replica(groups=self.groups)
            at, edges, rows = self._retry("snapshot", lambda: reread(self.client, self.universe, 0, self.groups))
            self.replica.load_snapshot(at, edges, rows)
            self.resume = ResumePoint(min(at.values()))
            self.stats["starts"] = 1
            self.stats["snapshot"] = sorted(set(at.values()))
        self.save(force=True)

    def _resync(self, pid, rng, min_ts):
        vids = _in_range(self.universe, rng)
        at, edges, rows = self._retry("resync re-read", lambda: reread(self.client, vids, min_ts, self.groups))
        self.replica.load_snapshot(at, edges, rows)
        self.stats.setdefault("resync_log", []).append(
            [pid, list(rng) if rng else None, min_ts, sorted(set(at.values()))])
        self.resume.resync_done(partition=pid, range=rng, at=min(at.values()) if at else None)
        self.stats["resyncs_redone"] += 1

    def save(self, force=False):
        now = time.monotonic()
        if not force and now - self._saved_at < 0.1:
            return
        self._saved_at = now
        self.stats["watermark"] = self.resume.since_ts()
        tmp = self.since_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"replica": self.replica.to_json(), "resume": self.resume.state(), "stats": self.stats}, f)
        os.replace(tmp, self.since_file)

    def handle(self, d):
        self.resume.observe(d)
        self.stats["deltas"] += 1
        n = len(self.order.violations)
        self.order.see(d)
        if len(self.order.violations) > n:
            self.stats.setdefault("out_of_order", []).append(self.order.violations[-1])
        self.replica.apply(d)
        if d.topology is not None:
            kind, other, at = d.topology
            self.stats["topology"].append([kind, d.partition, other, at])
        if d.resync:
            # Re-read above everything this delta says was lost: a newer
            # snapshot is always safe (older changes it holds are ignored
            # when the stream re-sends them), an older one is not.
            self.stats["resyncs"] += 1
            self._resync(d.partition, d.range, max(d.ts, d.closed_ts, d.snapshot_ts))
            self.save(force=True)
        elif d.watermark is not None:
            self.save()

    def run(self, until):
        """Follow the stream until the watermark reaches until() (None: not
        known yet) with nothing left to redo."""
        while True:
            try:
                since = self.resume.since_ts()
                self.order.begin(since)
                for d in self.client.subscribe(since, groups=self.groups):
                    self.handle(d)
                    t = until()
                    if t is not None and self.resume.since_ts() >= t and not self.resume.pending():
                        self.save(force=True)
                        return
            except SamplingError as e:
                print(f"replica: stream broke: {e!r}; resuming from {self.resume.since_ts()}", file=sys.stderr, flush=True)
                time.sleep(0.2)


def _until(args):
    if args.until_ts is not None:
        return lambda: args.until_ts
    cache = {}

    def read():
        if "t" in cache:
            return cache["t"]
        now = time.monotonic()
        if now - cache.get("polled", 0) < 0.05:
            return None
        cache["polled"] = now
        try:
            with open(args.until_file) as f:
                text = f.read().strip()
        except FileNotFoundError:
            return None
        if not text:
            return None
        cache["t"] = int(text)
        return cache["t"]
    return read


def main(argv=None):
    from .client import Client

    p = argparse.ArgumentParser(prog="triegraph.replica")
    p.add_argument("--addr", required=True)
    p.add_argument("--groups", default="")
    p.add_argument("--vids", required=True, help="LO:HI[,LO:HI...], HI exclusive: the vertices to hold")
    p.add_argument("--since-file", required=True, help="checkpoint; resumed from when present")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--until-ts", type=int)
    g.add_argument("--until-file", help="a file the stop timestamp will be written to")
    p.add_argument("--out", required=True)
    p.add_argument("--dump", help="also write the final state, every key with its timestamp, here")
    p.add_argument("--small-window", action="store_true",
                   help="hold gRPC's receive window at 64 KiB (no BDP growth), so a stopped replica's "
                        "stream backs up within a few deltas and the node's send timeout drops it")
    args = p.parse_args(argv)
    groups = [x for x in args.groups.split(",") if x]

    opts = [("grpc.http2.bdp_probe", 0), ("grpc.http2.lookahead_bytes", 64 << 10)] if args.small_window else []
    client = Client(args.addr, deadline=30.0, channel_options=opts)
    d = Driver(client, groups, _universe(args.vids), args.since_file)
    d.start()
    print(f"replica: started (start {d.stats['starts']}) from {d.resume.since_ts()}", flush=True)
    d.run(_until(args))
    out = dict(d.replica.digest(), **d.stats)
    tmp = args.out + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.replace(tmp, args.out)
    if args.dump:
        with open(args.dump, "w") as f:
            json.dump(d.replica.to_json(), f)
    print(f"replica: done at watermark {d.resume.since_ts()}: {json.dumps(out)}", flush=True)
    client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

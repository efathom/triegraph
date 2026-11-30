"""Structural deltas, decoded (design 2026-11-28 §4.3, §5.5).

subscribe() yields Delta objects exactly as the server sent them; it keeps
no state and routes nothing. The proto's GraphDelta comment is the contract;
the consumer's shape of it:

- closed_ts is per chunk. One timestamp may span several GraphDeltas of a
  partition; only the last chunk carries a closed_ts >= that timestamp, so
  a consumer may advance its clock only on that one.
- features[group] is a list of FeatureRows, one per (dtype, dims) the
  group's rows came in; iterate the list to reach every row.
- feature_deletes[group] holds the group's deleted vids once per group (not
  per shape). A group may appear there with no entry in features.
- watermark (merged stream only; None on other deltas): every change with
  ts <= watermark in every subscribed partition has been delivered.
- resync: changes after the subscribed since_ts were lost. Re-read `range`
  by vid (the partition may no longer exist: refresh the range's current
  owner, not the partition) at a snapshot >= snapshot_ts. May repeat.
  snapshot_ts 0 is a floorless resync: no floor is known, but the re-read
  is still owed.
- topology: (kind, other, at) for a split or merge.

Resuming after a reconnect: feed every Delta to ResumePoint.observe(); call
resync_done(partition=/range=) when a resync's re-read finishes; subscribe
again from since_ts() (min of the last watermark and the floors of pending
resyncs), then redo every resync in pending() -- including floorless ones,
which since_ts() does not reflect. A consumer that checkpoints across a
process restart saves ResumePoint.state() with what it has applied and
restores it with ResumePoint.from_state() (triegraph.replica does).
"""
from dataclasses import dataclass, field

import numpy as np
import torch

from . import blocks
from .blocks import as_tensor
from .rpc import sampling_pb2 as pb

_KINDS = {pb.TopologyEvent.SPLIT: "split", pb.TopologyEvent.BORN: "born",
          pb.TopologyEvent.MERGED_FROM: "merged_from", pb.TopologyEvent.MERGED_INTO: "merged_into"}


@dataclass
class Edges:
    """Edge columns of a delta, int64 views over the message bytes. seed
    (= src), hop and weights are not exposed."""
    src: torch.Tensor
    dst: torch.Tensor
    etype: torch.Tensor
    _keep: object = None


@dataclass
class FeatureRows:
    """Rows set or replaced for one group in one delta, in one row shape:
    rows is (len(vids), dims). Deletes are not here: see Delta.feature_deletes."""
    group: str
    vids: torch.Tensor
    rows: torch.Tensor


@dataclass
class Delta:
    ts: int
    partition: int
    closed_ts: int
    inserted: "Edges | None"
    deleted: "Edges | None"
    # group -> one FeatureRows per row shape (dtype, dims) the group's rows
    # came in; iterate the list to reach every row.
    features: dict = field(default_factory=dict)
    # group -> vids whose row was removed, once per group (never repeated
    # per shape); present even when the group has no rows in this delta.
    feature_deletes: dict = field(default_factory=dict)
    watermark: "int | None" = None
    resync: bool = False
    range: "tuple[int, int] | None" = None  # [lo, hi), hi == 0 unbounded
    snapshot_ts: int = 0
    topology: "tuple[str, int, int] | None" = None  # (kind, other, at)


def _edges(buf):
    if not buf:
        return None
    cols = blocks.decode_edges(buf)
    return Edges(as_tensor(cols["src"].view(np.int64)), as_tensor(cols["dst"].view(np.int64)),
                 as_tensor(cols["etype"].view(np.int16)), buf)


def _vids(buf):
    return as_tensor(blocks.decode_vids(buf).view(np.int64))


def _features(fds):
    """(features, deletes): one FeatureRows per (dtype, dims) per group, and
    each group's deleted vids concatenated once. A delete-only FeatureDelta
    (dims 0, no vids) yields deletes and no rows entry."""
    shapes, dels, out = {}, {}, {}
    for fd in fds:
        d = _vids(fd.deleted)
        if d.shape[0]:
            dels.setdefault(fd.group, []).append(d)
        vids = _vids(fd.vids)
        if vids.shape[0] == 0:
            continue
        dt = np.dtype("<f4") if fd.dtype == pb.FP32 else np.dtype("<f2")
        rows = np.frombuffer(fd.rows, dtype=dt)
        if rows.size != vids.shape[0] * fd.dims:
            raise ValueError(f"feature delta {fd.group!r}: {rows.size} values for {vids.shape[0]} vids x {fd.dims} dims")
        shapes.setdefault((fd.group, fd.dtype, fd.dims), []).append((vids, as_tensor(rows.reshape(vids.shape[0], fd.dims))))
    for (g, _, _), items in shapes.items():
        out.setdefault(g, []).append(FeatureRows(g, torch.cat([v for v, _ in items]), torch.cat([r for _, r in items])))
    return out, {g: torch.cat(v) for g, v in dels.items()}


def decode_delta(d):
    topo = None
    if d.HasField("topology"):
        topo = (_KINDS.get(d.topology.kind, "unspecified"), d.topology.other, d.topology.at)
    feats, dels = _features(d.features)
    return Delta(
        ts=d.ts, partition=d.partition_id, closed_ts=d.closed_ts,
        inserted=_edges(d.inserted), deleted=_edges(d.deleted),
        features=feats, feature_deletes=dels,
        watermark=d.watermark if d.watermark else None,
        resync=d.resync, range=(d.range.lo, d.range.hi) if d.HasField("range") else None,
        snapshot_ts=d.snapshot_ts, topology=topo)


class ResumePoint:
    """What a trainer needs to resume subscribe() after a reconnect.

    Feed every Delta to observe(); call resync_done() once a resync's
    re-read is finished; subscribe again from since_ts(). That is the
    minimum of the last watermark and the snapshot_ts of every resync not
    yet done (the watermark may pass a resync's snapshot before the
    consumer has re-read, so resuming from the watermark alone would lose
    the redo). A resync with snapshot_ts 0 names no floor ("re-read at a
    refreshed snapshot") and does not pin since_ts; it is still in
    pending(), which a trainer must redo after reconnecting whatever
    since_ts() says. A resync repeats (an undated loss, then a dated one): each
    is tracked, and resync_done(partition=p) clears all of p's; with at=
    (the snapshot_ts the re-read ran at) only those whose floor is at or
    below it, so a later resync needing a newer snapshot stays. A resync
    for a partition that no longer exists is cleared by its range.
    """

    def __init__(self, since_ts=0):
        self._watermark = since_ts
        self._pending = []  # (partition, range, snapshot_ts)

    def observe(self, delta):
        if delta.watermark is not None:
            self._watermark = max(self._watermark, delta.watermark)
        if delta.resync:
            self._pending.append((delta.partition, delta.range, delta.snapshot_ts))

    def resync_done(self, partition=None, range=None, at=None):
        """The re-read of `partition` and/or `range` finished: drop the
        resyncs naming either. With `at` (the snapshot_ts the re-read ran
        at), only resyncs whose floor is at or below it: a floorless one
        (0) always is; one with a higher floor is still owed. Returns how
        many were cleared; with neither partition nor range, ValueError."""
        if partition is None and range is None:
            raise ValueError("resync_done needs a partition or a range")
        before = len(self._pending)
        self._pending = [(p, r, ts) for p, r, ts in self._pending
                         if not (((partition is not None and p == partition) or (range is not None and r == tuple(range)))
                                 and (at is None or ts <= at))]
        return before - len(self._pending)

    def pending(self):
        """The unfinished resyncs as (partition, range, snapshot_ts)."""
        return list(self._pending)

    def since_ts(self):
        return min([self._watermark] + [ts for _, _, ts in self._pending if ts > 0])

    def state(self):
        """A JSON-able copy, for a consumer that checkpoints to disk: a
        process restart is a reconnect too."""
        return {"watermark": self._watermark,
                "pending": [[p, list(r) if r else None, ts] for p, r, ts in self._pending]}

    @classmethod
    def from_state(cls, state):
        rp = cls(state["watermark"])
        rp._pending = [(p, tuple(r) if r else None, ts) for p, r, ts in state["pending"]]
        return rp

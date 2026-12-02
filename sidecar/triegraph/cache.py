"""A trainer-side feature cache (design 2026-11-30, M4-6c; DCI admission).

Admission is static, from a pre-pass: count_pass() samples one epoch the
way Batches will and counts how often each vertex appears; admit() keeps
the `capacity` most frequent that have a row. Misses are never admitted
during training.

Coherence comes from the delta stream (CacheFollower applies it): a
feature set or delete for a cached vid evicts it -- no tombstone, no
refetch, so the next read misses and reads fresh. A resync with a range
evicts the cached vids in [lo, hi) (hi 0 = unbounded); one with no known
floor (snapshot_ts 0) empties the cache. Admission is never re-run
implicitly: the hit rate after a resync is reported, not assumed.

Re-admitting while a CacheFollower runs skips the changes between the new
rows' snapshot and the follower's position: stop the follower, admit, and
start a new one from the admission's `at`.

Position: the cache's rows are as of `watermark`, which moves only with
an applied merged-stream watermark. A sample at snapshot S may use cached
rows only once watermark >= S; lookup waits for that (bounded), else
serves no hits for the batch. So no served row is older than its sample.
"""
import threading
from collections import Counter

import torch

from .blocks import vid_i64

_U64 = (1 << 64) - 1


def count_pass(client, seeds, fanout, *, batch_size, rng_seed, etypes=()):
    """vid -> appearances (seeds and sampled neighbours) over one epoch of
    sample() calls, batch i with RNG seed rng_seed + i as Batches draws."""
    counts = Counter()
    seeds = list(seeds)
    for i in range((len(seeds) + batch_size - 1) // batch_size):
        part = seeds[i * batch_size:(i + 1) * batch_size]
        counts.update(vid_i64(s) for s in part)
        for h in client.sample(part, fanout, etypes=etypes, seed=rng_seed + i):
            counts.update(h.dst.tolist())
    return counts


class FeatureCache:
    def __init__(self, capacity, dims, *, group, device="cpu", dtype=torch.float32):
        self.capacity, self.dims, self.group = capacity, dims, group
        self.device, self.dtype = torch.device(device), dtype
        self._rows = torch.zeros(capacity, dims, dtype=dtype, device=self.device)
        self._slot = {}  # vid -> slot
        self._free = list(range(capacity - 1, -1, -1))
        self._cond = threading.Condition()
        self.watermark = 0
        self._stats = Counter()

    def admit(self, counts, fetch, *, at):
        """Replace the contents with the `capacity` most frequent vids of
        counts (ties: smaller vid first) that fetch(vids) finds rows for.
        fetch returns (vids, rows) or (vids, rows, origins) as
        Client.features does; `at` becomes the watermark. With origins,
        every row must have been read at a snapshot >= at, else ValueError
        and the cache is unchanged: a row older than the watermark would
        skip the changes between the two. Rows are fetched without holding
        the cache, so lookups keep serving the previous admission until
        the swap. Returns the number of rows admitted."""
        ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0] & _U64))
        rows = torch.zeros(self.capacity, self.dims, dtype=self.dtype, device=self.device)
        slot = {}
        for start in range(0, len(ranked), max(self.capacity, 1)):
            if len(slot) >= self.capacity:
                break
            want = [vid_i64(v) for v, _ in ranked[start:start + self.capacity]]
            got_v, got_r, *rest = fetch(torch.tensor(want, dtype=torch.int64))
            for _pid, ts, _lo, _hi in (rest[0] if rest else ()):
                if ts < at:
                    raise ValueError(f"admit: rows read at snapshot {ts}, older than at={at}")
            got = {int(v): i for i, v in enumerate(got_v.tolist())}
            for v in want:
                if len(slot) >= self.capacity:
                    break
                if v in got and v not in slot:
                    s = len(slot)
                    rows[s] = got_r[got[v]].to(self.device, self.dtype)
                    slot[v] = s
        with self._cond:
            self._rows, self._slot = rows, slot
            self._free = list(range(self.capacity - 1, len(slot) - 1, -1))
            self.watermark = at
            self._cond.notify_all()
        return len(slot)

    def vids(self):
        with self._cond:
            return sorted(self._slot)

    def lookup(self, vids, at_least, wait=2.0, with_watermark=False):
        """(rows, hit_mask) for vids: rows on the cache's device, zero where
        missed. No hits at all unless watermark >= at_least within `wait`.
        with_watermark adds the watermark the hits are as of."""
        vl = vids.tolist()
        rows = torch.zeros(len(vl), self.dims, dtype=self.dtype, device=self.device)
        hit = torch.zeros(len(vl), dtype=torch.bool)
        with self._cond:
            if self.watermark < at_least:
                self._cond.wait_for(lambda: self.watermark >= at_least, timeout=wait)
            if self.watermark < at_least:
                self._stats["misses"] += len(vl)
                self._stats["behind"] += 1
                return (rows, hit, self.watermark) if with_watermark else (rows, hit)
            pos, slots = [], []
            for i, v in enumerate(vl):
                s = self._slot.get(v)
                if s is not None:
                    pos.append(i)
                    slots.append(s)
            if pos:
                p = torch.tensor(pos)
                rows[p.to(self.device)] = self._rows[torch.tensor(slots, device=self.device)]
                hit[p] = True
            self._stats["hits"] += len(pos)
            self._stats["misses"] += len(vl) - len(pos)
            wm = self.watermark
        return (rows, hit, wm) if with_watermark else (rows, hit)

    def _evict(self, v):
        s = self._slot.pop(v, None)
        if s is not None:
            self._free.append(s)
            self._stats["evictions"] += 1

    def apply(self, delta):
        """Evict what delta changes for this cache's group; advance the
        watermark from a merged-stream watermark."""
        with self._cond:
            for fr in delta.features.get(self.group, ()):
                for v in fr.vids.tolist():
                    self._evict(v)
            dels = delta.feature_deletes.get(self.group)
            if dels is not None:
                for v in dels.tolist():
                    self._evict(v)
            if delta.resync:
                self._stats["resyncs"] += 1
                if delta.snapshot_ts == 0 or delta.range is None:
                    for v in list(self._slot):
                        self._evict(v)
                else:
                    lo, hi = delta.range
                    for v in list(self._slot):
                        u = v & _U64
                        if u >= lo and (hi == 0 or u < hi):
                            self._evict(v)
            if delta.watermark is not None and delta.watermark > self.watermark:
                self.watermark = delta.watermark
                self._cond.notify_all()

    def stats(self):
        with self._cond:
            return {"size": len(self._slot), "hits": self._stats["hits"], "misses": self._stats["misses"],
                    "evictions": self._stats["evictions"], "resyncs": self._stats["resyncs"],
                    "behind": self._stats["behind"], "watermark": self.watermark}


class CacheFollower:
    """Applies the delta stream to a FeatureCache on a daemon thread.

    Subscribes (merged stream, the cache's group) from resume.since_ts();
    each delta is observed by the ResumePoint and applied to the cache. A
    resync is done once the cache has evicted it: eviction IS the re-read,
    since later misses read fresh. On a stream error or end, records error,
    waits reconnect_wait and resubscribes from the resume point. The cache's
    watermark moves only through applied deltas, so a dead stream freezes
    it and lookups for newer samples get no hits."""

    def __init__(self, client, cache, *, since_ts, reconnect_wait=1.0):
        from .deltas import ResumePoint
        self.client, self.cache, self.reconnect_wait = client, cache, reconnect_wait
        self.resume = ResumePoint(since_ts)
        self.error = None
        self._stop = threading.Event()
        self._thread = None
        self._cancel = None

    def start(self):
        self._thread = threading.Thread(target=self._run, name="triegraph-cache-follower", daemon=True)
        self._thread.start()
        return self

    def alive(self):
        return self._thread is not None and self._thread.is_alive()

    def stop(self, timeout=5.0):
        """Stop and join. Returns whether the thread has stopped: a caller
        about to re-admit must not proceed while it still applies deltas."""
        self._stop.set()
        cancel = self._cancel
        if cancel is not None:
            cancel()
        if self._thread is not None:
            self._thread.join(timeout)
        return not self.alive()

    def _run(self):
        while not self._stop.is_set():
            try:
                stream, self._cancel = self.client.subscription(self.resume.since_ts(), groups=[self.cache.group])
                if self._stop.is_set():
                    self._cancel()
                    return
                for d in stream:
                    if self._stop.is_set():
                        return
                    # Applied first: a delta whose apply fails must not move
                    # the resume point past it, or its evictions are lost.
                    self.cache.apply(d)
                    self.resume.observe(d)
                    if d.resync:
                        self.resume.resync_done(partition=d.partition, range=d.range)
            except Exception as e:  # noqa: BLE001 -- any stream failure reconnects
                if self._stop.is_set():
                    return
                self.error = e
            self._stop.wait(self.reconnect_wait)

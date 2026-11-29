"""Structural deltas, decoded (design 2026-11-28 §4.3, §5.5).

subscribe() yields Delta objects exactly as the server sent them. Reading
the proto's GraphDelta comment is the contract; the short version:

- Per-partition deltas carry closed_ts. One timestamp may span several
  deltas; only the last carries a closed_ts >= that timestamp.
- features: one FeatureRows per group (a group split over several wire
  FeatureDeltas, because its row shapes differ, is concatenated).
- watermark (merged stream): everything at or below it, in every
  subscribed partition, has been delivered.
- resync: changes after the subscribed since_ts were lost. Re-read `range`
  (by vid, after refreshing its current owner; the partition may be gone)
  at a snapshot at or after snapshot_ts. May repeat.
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
    """Edge columns of a delta, int64 views over the message bytes (seed is
    src on the wire and is not exposed)."""
    src: torch.Tensor
    dst: torch.Tensor
    etype: torch.Tensor
    _keep: object = None


@dataclass
class FeatureRows:
    """One group's changes in one delta: rows (len(vids), dims) set or
    replaced for vids, and vids whose row was removed."""
    group: str
    vids: torch.Tensor
    rows: torch.Tensor
    deleted: torch.Tensor
    # Further FeatureRows of the same group whose row dims differ from
    # these (one tensor has one dims); empty in the common case.
    extra: list = field(default_factory=list)


@dataclass
class Delta:
    ts: int
    partition: int
    closed_ts: int
    inserted: "Edges | None"
    deleted: "Edges | None"
    features: dict = field(default_factory=dict)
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
    parts = {}
    for fd in fds:
        dt = np.dtype("<f4") if fd.dtype == pb.FP32 else np.dtype("<f2")
        vids = _vids(fd.vids)
        rows = np.frombuffer(fd.rows, dtype=dt)
        if rows.size != vids.shape[0] * fd.dims:
            raise ValueError(f"feature delta {fd.group!r}: {rows.size} values for {vids.shape[0]} vids x {fd.dims} dims")
        parts.setdefault(fd.group, []).append((vids, as_tensor(rows.reshape(vids.shape[0], fd.dims)), _vids(fd.deleted)))
    out = {}
    for g, ps in parts.items():
        by_dims = {}
        for v, r, dele in ps:
            by_dims.setdefault(r.shape[1], []).append((v, r, dele))
        groups = []
        for items in by_dims.values():  # same dims: stack (dtypes promote to float32 if they differ)
            if len(items) == 1:
                groups.append(FeatureRows(g, *items[0]))
            else:
                rows = [r if len({x[1].dtype for x in items}) == 1 else r.float() for _, r, _ in items]
                groups.append(FeatureRows(g, torch.cat([v for v, _, _ in items]), torch.cat(rows),
                                          torch.cat([d for _, _, d in items])))
        out[g] = groups[0]
        out[g].extra = groups[1:]
    return out


def decode_delta(d):
    topo = None
    if d.HasField("topology"):
        topo = (_KINDS.get(d.topology.kind, "unspecified"), d.topology.other, d.topology.at)
    return Delta(
        ts=d.ts, partition=d.partition_id, closed_ts=d.closed_ts,
        inserted=_edges(d.inserted), deleted=_edges(d.deleted),
        features=_features(d.features),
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
    the redo). A resync repeats (an undated loss, then a dated one): each
    is tracked, and resync_done(partition=p) clears all of p's. A resync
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

    def resync_done(self, partition=None, range=None):
        """The re-read of `partition` and/or `range` finished: drop the
        resyncs naming either."""
        self._pending = [(p, r, ts) for p, r, ts in self._pending
                         if not ((partition is not None and p == partition) or (range is not None and r == tuple(range)))]

    def pending(self):
        """The unfinished resyncs as (partition, range, snapshot_ts)."""
        return list(self._pending)

    def since_ts(self):
        return min([self._watermark] + [ts for _, _, ts in self._pending])

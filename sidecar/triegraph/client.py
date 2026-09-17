"""The trainer-facing client (design 2026-09-14 §3-§5).

Every tensor a Hop carries is a view: the edge columns over the gRPC
message's bytes, the feature rows over the node's mapped group file.
Feature spans are valid while the sampling stream is open -- the server
releases them when it ends -- so a Hop kept past the next sample() must
be materialize()d first.
"""
import os
import warnings
from dataclasses import dataclass, field
from typing import Iterator

import grpc
import numpy as np
import torch

from . import blocks
from .arenas import GroupFile, group_path
from .errors import ArenaMismatch, ConcurrentSample, FeaturesUnavailable, SnapshotStale, status_to_error
from .rpc import sampling_pb2 as pb
from .rpc import sampling_pb2_grpc as pbg

POLICIES = {"uniform": pb.UNIFORM, "edge_weight": pb.EDGE_WEIGHT, "ppr": pb.PPR_BIASED}


def as_tensor(arr):
    """torch.from_numpy without the read-only warning: the arrays here
    view bytes objects and read-only mappings on purpose, and torch's
    warning is about writes we never make."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        return torch.from_numpy(arr)


@dataclass
class Refresh:
    snapshot_ts: int
    rebuilt: bool
    reason: str


@dataclass
class FeatureView:
    group: str
    vids: torch.Tensor
    tensor: torch.Tensor
    copied: bool
    partitions: dict = field(default_factory=dict)  # partition -> generation


@dataclass
class Hop:
    """... vids are int64: torch has no uint64, so an id at or above 2**63
    reads negative; reinterpret with .numpy().view("<u8") when it matters."""

    hop: int
    seed: torch.Tensor
    src: torch.Tensor
    dst: torch.Tensor
    etype: torch.Tensor
    frontier: torch.Tensor
    snapshots: dict
    unrouted: int
    features: dict = field(default_factory=dict)
    _keep: tuple = ()  # the bytes the edge views alias

    def materialize(self):
        """Copy every feature view out of the mapped file, so this hop
        may be held past the stream. Returns self."""
        for name, fv in self.features.items():
            if not fv.copied:
                self.features[name] = FeatureView(fv.group, fv.vids.clone(), fv.tensor.clone(), True, dict(fv.partitions))
        return self


class Client:
    def __init__(self, addr, *, features_dir=None, deadline=60.0):
        self.addr = addr
        self.features_dir = features_dir
        self.deadline = deadline
        self._channel = grpc.insecure_channel(addr)
        self._stub = pbg.SamplingStub(self._channel)
        self._open = None  # the generator currently holding spans, if any
        self._groups = {}  # (pid, group) -> GroupFile of the newest generation seen

    def close(self):
        self._channel.close()

    def sample(self, seeds, fanout, *, groups=(), etypes=(), ts=0, policy="uniform",
               with_replacement=False, seed=0) -> Iterator[Hop]:
        if policy not in POLICIES:
            raise ValueError(f"policy {policy!r}; want one of {sorted(POLICIES)}")
        req = pb.SampleRequest(ts=ts, seeds=[int(s) for s in seeds], fanout=[int(k) for k in fanout],
                               policy=POLICIES[policy], with_replacement=with_replacement,
                               etypes=[int(e) for e in etypes], feature_groups=list(groups), seed=seed)
        return self._stream(req)

    def sample_all(self, seeds, fanout, **kw):
        return list(self.sample(seeds, fanout, **kw))

    def _stream(self, req):
        if self._open is not None:
            raise ConcurrentSample("a previous sample() is still open; exhaust or close it first")
        token = object()
        self._open = token
        try:
            for block in self._blocks(req):
                yield self._hop(block, req)
        finally:
            if self._open is token:
                self._open = None

    def _blocks(self, req):
        """The blocks of one request. FAILED_PRECONDITION before the first
        block means a partition's snapshot is older than req.ts: refresh
        the partitions the message names and retry once. A second refusal
        propagates -- something else is holding the snapshot back."""
        for attempt in range(2):
            try:
                stream = self._stub.SampleNeighbors(req, timeout=self.deadline)
                first = True
                for block in stream:
                    first = False
                    yield block
                return
            except grpc.RpcError as e:
                err = status_to_error(e)
                if isinstance(err, SnapshotStale) and attempt == 0 and first and err.partitions:
                    for pid in err.partitions:
                        self.refresh(pid)
                    continue
                raise err from None

    def _group(self, partition, group, generation):
        """The mapped file for a ref, or None if it is not there (no
        features_dir, or the generation was replaced). One mapping per
        (partition, group); a newer generation displaces the older, which
        unmaps once the last view over it is gone."""
        if self.features_dir is None:
            return None
        key = (partition, group)
        g = self._groups.get(key)
        if g is not None and g.generation == generation:
            return g
        path = group_path(self.features_dir, partition, group, generation)
        if not os.path.exists(path):
            return None
        g = GroupFile(path)  # raises ArenaMismatch on a bad file
        self._groups[key] = g
        return g

    def _features(self, block, req):
        """Every group asked for, as one FeatureView per group: views when
        every ref of the group resolved to a span, else one copied tensor in
        ref order followed by GetFeatures rows for frontier vertices no ref
        covered."""
        out = {}
        frontier = blocks.decode_vids(block.frontier)
        for name in req.feature_groups:
            refs = [r for r in block.features if r.group == name]
            covered = set()
            parts = {}
            views, vid_parts = [], []
            copied = False
            for r in refs:
                vids = blocks.decode_vids(r.vids)
                covered.update(int(v) for v in vids)
                parts[r.partition_id] = r.generation
                if r.rows == 0:
                    continue
                g = self._group(r.partition_id, name, r.generation)
                if g is not None:
                    if (g.dims, g.dtype) != (r.dims, np.dtype("<f4") if r.dtype == pb.FP32 else np.dtype("<f2")):
                        raise ArenaMismatch(f"{g.path}: {g.dims} dims {g.dtype}, ref says {r.dims} dims dtype {r.dtype}")
                    views.append(g.span(r.offset, r.length))
                else:
                    _, rows = self.features(name, vids)
                    views.append(rows.numpy())
                    copied = True
                vid_parts.append(vids)
            missing = [int(v) for v in frontier if int(v) not in covered]
            # A ref with rows == 0 means the group does not exist on that
            # partition at all (internal/server/features.go's Refs: "g ==
            # nil" answers with an empty ref, not an error). If every ref
            # seen says so, the group is confirmed absent -- GetFeatures
            # would only rediscover the same thing -- so skip the fetch
            # rather than raise on frontier vertices no ref claimed.
            confirmed_absent = bool(refs) and all(r.rows == 0 for r in refs)
            if missing and not confirmed_absent:
                got_vids, rows = self.features(name, missing)
                if rows.shape[0]:
                    views.append(rows.numpy())
                    vid_parts.append(got_vids.numpy().view("<u8"))
                    copied = True
            if not views:
                out[name] = FeatureView(name, torch.empty(0, dtype=torch.int64), torch.empty(0, 0), False, parts)
                continue
            if len(views) == 1 and not copied:
                tensor = as_tensor(views[0])
                vids_t = as_tensor(vid_parts[0].view(np.int64))
            else:
                tensor = as_tensor(np.concatenate(views))
                vids_t = as_tensor(np.concatenate(vid_parts).view(np.int64))
                copied = True
            out[name] = FeatureView(name, vids_t, tensor, copied, parts)
        return out

    def _hop(self, block, req):
        cols = blocks.decode_edges(block.edges)
        frontier = blocks.decode_vids(block.frontier)
        return Hop(
            hop=block.hop,
            seed=as_tensor(cols["seed"].view(np.int64)),
            src=as_tensor(cols["src"].view(np.int64)),
            dst=as_tensor(cols["dst"].view(np.int64)),
            etype=as_tensor(cols["etype"].view(np.int16)),
            frontier=as_tensor(frontier.view(np.int64)),
            snapshots={s.partition_id: s.snapshot_ts for s in block.snapshots},
            unrouted=block.unrouted,
            features=self._features(block, req),
            _keep=(block.edges, block.frontier),
        )

    def refresh(self, partition):
        try:
            r = self._stub.RefreshSnapshot(pb.RefreshRequest(partition_id=partition), timeout=self.deadline)
        except grpc.RpcError as e:
            raise status_to_error(e) from None
        return Refresh(r.snapshot_ts, r.rebuilt, r.reason)

    def features(self, group, vids):
        """GetFeatures: (vids, rows) as tensors, copied. Rows the node has
        no row for are absent from vids."""
        req = pb.FeatureRequest(group=group, vids=np.asarray(vids, dtype="<u8").tobytes())
        got_vids, tensors = [], []
        try:
            for b in self._stub.GetFeatures(req, timeout=self.deadline):
                dt = np.dtype("<f4") if b.dtype == pb.FP32 else np.dtype("<f2")
                tensors.append(np.frombuffer(b.tensor, dtype=dt).reshape(b.rows, b.dims).copy())
                got_vids.append(np.frombuffer(b.vids, dtype="<u8").copy())
        except grpc.RpcError as e:
            raise status_to_error(e, features=True, group=group) from None
        if not tensors:
            return torch.empty(0, dtype=torch.int64), torch.empty(0, 0)
        return (as_tensor(np.concatenate(got_vids).view(np.int64)), as_tensor(np.concatenate(tensors)))

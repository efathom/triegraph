"""The trainer-facing client (design 2026-09-14 §3-§5).

Every tensor a Hop carries is a view: the edge columns over the gRPC
message's bytes, the feature rows over the node's mapped group file.
Feature spans are valid while the sampling stream is open -- the server
releases them when it ends -- so a Hop kept past the next sample() must
be materialize()d first.
"""
import warnings
from dataclasses import dataclass, field
from typing import Iterator

import grpc
import numpy as np
import torch

from . import blocks
from .errors import ConcurrentSample, status_to_error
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
        """The blocks of one request, with the snapshot rule handled:
        FAILED_PRECONDITION on the first block refreshes the partitions
        named and retries once (Task 5 fills this in; until then a plain
        stream)."""
        try:
            yield from self._stub.SampleNeighbors(req, timeout=self.deadline)
        except grpc.RpcError as e:
            raise status_to_error(e) from None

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
            features={},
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

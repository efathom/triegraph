"""The trainer-facing client (design 2026-09-14 §3-§5).

Every tensor a Hop carries is a view: the edge columns over the gRPC
message's bytes, the feature rows over the node's mapped group file.
Feature spans are valid while the sampling stream is open -- the server
releases them when it ends -- so a Hop kept past the next sample() must
be materialize()d first.
"""
import os
from dataclasses import dataclass, field
from typing import Iterator

import grpc
import numpy as np
import torch

from . import blocks
from .blocks import as_tensor
from .deltas import Delta, decode_delta
from .arenas import GroupFile, group_path
from .errors import ArenaMismatch, ConcurrentSample, SnapshotStale, status_to_error
from .rpc import sampling_pb2 as pb
from .rpc import sampling_pb2_grpc as pbg

POLICIES = {"uniform": pb.UNIFORM, "edge_weight": pb.EDGE_WEIGHT, "ppr": pb.PPR_BIASED}

# The server's message cap (spec 11.4, internal/rpc MaxMessageBytes), which
# the channel must mirror: grpc's default receive cap is 4 MiB, and one
# hop-1 block of a 1024 x [25, 10] mini-batch on ogbn-products is ~8 MB.
MAX_MESSAGE_BYTES = 32 << 20
CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
    ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
]


@dataclass
class Refresh:
    snapshot_ts: int
    rebuilt: bool
    reason: str


@dataclass
class FeatureView:
    """One group's rows for a hop's frontier, vids parallel to tensor.
    Unless copied, tensor is a READ-ONLY view over the mapped group file:
    an in-place op on it (add_, index assignment) is a SIGBUS, not a
    Python exception. materialize() the hop, or .clone() the tensor,
    before writing."""

    group: str
    vids: torch.Tensor
    tensor: torch.Tensor
    copied: bool
    partitions: dict = field(default_factory=dict)  # partition -> generation


@dataclass
class Hop:
    """One block of a sample() stream, every tensor a read-only view: the
    edge columns over the message's bytes, each FeatureView over the
    mapped group file. In-place ops on any of them are undefined -- a
    feature view SIGBUSes -- so materialize() (or .clone()) first.

    vids are int64: torch has no uint64, so an id at or above 2**63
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
    def __init__(self, addr, *, features_dir=None, deadline=60.0, channel_options=()):
        """channel_options are extra gRPC channel arguments, after the
        message-size caps."""
        self.addr = addr
        self.features_dir = features_dir
        self.deadline = deadline
        self._channel = grpc.insecure_channel(addr, options=CHANNEL_OPTIONS + list(channel_options))
        self._stub = pbg.SamplingStub(self._channel)
        self._open = None  # the generator currently holding spans, if any
        self._groups = {}  # (pid, group) -> GroupFile of the newest generation seen

    def close(self):
        """Close the channel and every mapped group file. Views still
        held keep their mapping alive; the client holds nothing after."""
        self._channel.close()
        for g in self._groups.values():
            g.close()
        self._groups.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def sample(self, seeds, fanout, *, groups=(), etypes=(), ts=0, policy="uniform",
               with_replacement=False, seed=0) -> Iterator[Hop]:
        if policy not in POLICIES:
            raise ValueError(f"policy {policy!r}; want one of {sorted(POLICIES)}")
        req = pb.SampleRequest(ts=ts, seeds=[int(s) & 0xFFFFFFFFFFFFFFFF for s in seeds], fanout=[int(k) for k in fanout],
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
            first = True
            try:
                stream = self._stub.SampleNeighbors(req, timeout=self.deadline)
                try:
                    for block in stream:
                        first = False
                        yield block
                finally:
                    # A generator closed early (or dropped) cancels the call
                    # now, which is what releases the server's spans, rather
                    # than when GC reaches it. A no-op on a finished call.
                    stream.cancel()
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

    def _features(self, block, req, frontier):
        """Every group asked for, as one FeatureView per group: views when
        every ref of the group resolved to a span, else one copied tensor in
        ref order followed by GetFeatures rows for frontier vertices no ref
        covered. frontier is the block's decoded frontier column."""
        out = {}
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
                    # vids must be parallel to the span's rows; a server
                    # slip here would pair rows with the wrong vertices.
                    if len(vids) != r.rows or r.length != r.rows * g.width:
                        raise ArenaMismatch(f"{g.path}: ref says {r.rows} rows in {r.length} bytes with {len(vids)} vids; "
                                            f"want {r.rows * g.width} bytes and {r.rows} vids")
                    views.append(g.span(r.offset, r.length))
                    vid_parts.append(vids)
                else:
                    got_vids, rows, _ = self.features(name, vids)
                    if rows.shape[0]:
                        views.append(rows.numpy())
                        vid_parts.append(got_vids.numpy().view("<u8"))
                        copied = True
            missing = [int(v) for v in frontier if int(v) not in covered]
            if missing:
                got_vids, rows, _ = self.features(name, missing)
                if rows.shape[0]:
                    views.append(rows.numpy())
                    vid_parts.append(got_vids.numpy().view("<u8"))
                    copied = True
            if not views:
                # Shaped (0, dims) from the ref so torch.cat with a real
                # hop's view works; (0, 0) only when no ref said.
                dims = refs[0].dims if refs else 0
                dtype = torch.float16 if refs and refs[0].dtype == pb.FP16 else torch.float32
                out[name] = FeatureView(name, torch.empty(0, dtype=torch.int64), torch.empty(0, dims, dtype=dtype), False, parts)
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
        # Read each bytes field once: protobuf copies it out of the
        # message on every access, and the edge column is megabytes.
        edges, frontier_buf = block.edges, block.frontier
        cols = blocks.decode_edges(edges)
        frontier = blocks.decode_vids(frontier_buf)
        return Hop(
            hop=block.hop,
            seed=as_tensor(cols["seed"].view(np.int64)),
            src=as_tensor(cols["src"].view(np.int64)),
            dst=as_tensor(cols["dst"].view(np.int64)),
            etype=as_tensor(cols["etype"].view(np.int16)),
            frontier=as_tensor(frontier.view(np.int64)),
            snapshots={s.partition_id: s.snapshot_ts for s in block.snapshots},
            unrouted=block.unrouted,
            features=self._features(block, req, frontier),
            _keep=(edges, frontier_buf),
        )

    def refresh(self, partition):
        try:
            r = self._stub.RefreshSnapshot(pb.RefreshRequest(partition_id=partition), timeout=self.deadline)
        except grpc.RpcError as e:
            raise status_to_error(e) from None
        return Refresh(r.snapshot_ts, r.rebuilt, r.reason)

    def features(self, group, vids):
        """GetFeatures: (vids, rows, origins), copied. The node relays rows
        from any partition; origins lists (partition_id, snapshot_ts, start,
        stop) -- the row slice rows[start:stop] (and vids[start:stop]) that
        partition served, at that snapshot, so a consumer can tell which
        deltas already apply. Vids the cluster has no row for are absent."""
        req = pb.FeatureRequest(group=group, vids=np.asarray(vids, dtype="<u8").tobytes())
        got_vids, tensors, origins, n = [], [], [], 0
        try:
            for b in self._stub.GetFeatures(req, timeout=self.deadline):
                dt = np.dtype("<f4") if b.dtype == pb.FP32 else np.dtype("<f2")
                tensors.append(np.frombuffer(b.tensor, dtype=dt).reshape(b.rows, b.dims).copy())
                got_vids.append(np.frombuffer(b.vids, dtype="<u8").copy())
                origins.append((b.partition_id, b.snapshot_ts, n, n + b.rows))
                n += b.rows
        except grpc.RpcError as e:
            raise status_to_error(e, features=True, group=group) from None
        if not tensors:
            return torch.empty(0, dtype=torch.int64), torch.empty(0, 0), []
        return (as_tensor(np.concatenate(got_vids).view(np.int64)), as_tensor(np.concatenate(tensors)), origins)

    def subscribe(self, since_ts, *, partitions=(), groups=()) -> Iterator[Delta]:
        """SubscribeDeltas as a stream of Delta, one merged stream over the
        partitions (empty = every partition in the cluster), carrying the
        feature changes of `groups` (empty = edges and topology, no feature rows). Keeps no state
        and routes nothing: resyncs, topology events and watermarks are
        surfaced as they arrive; ResumePoint tracks what to resume from. A
        broken stream raises the typed error (Unavailable, ...)."""
        req = pb.DeltaSubscription(since_ts=since_ts, partition_ids=[int(p) for p in partitions],
                                   feature_groups=list(groups))
        it, cancel = self._subscription(req)
        try:
            yield from it
        finally:
            cancel()

    def subscription(self, since_ts, *, partitions=(), groups=()):
        """subscribe(), as (iterator of Delta, cancel). cancel() may be
        called from another thread: it ends the stream, so a reader blocked
        waiting on the server returns (the iterator raises Cancelled-mapped
        errors or simply ends). For a long-lived consumer thread."""
        req = pb.DeltaSubscription(since_ts=since_ts, partition_ids=[int(p) for p in partitions],
                                   feature_groups=list(groups))
        return self._subscription(req)

    def _subscription(self, req):
        stream = self._stub.SubscribeDeltas(req)  # no deadline: the stream is long-lived

        def it():
            try:
                for d in stream:
                    yield decode_delta(d)
            except grpc.RpcError as e:
                raise status_to_error(e) from None
            finally:
                stream.cancel()
        return it(), stream.cancel

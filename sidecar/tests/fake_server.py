"""An in-process Sampling server whose answers a test scripts. It speaks
the real wire format (packed columns from triegraph.blocks' inverse), so
the client under test exercises its real decode paths."""
import struct
from concurrent import futures

import grpc
import numpy as np

from triegraph.rpc import sampling_pb2 as pb
from triegraph.rpc import sampling_pb2_grpc as pbg


def encode_edges(seed, src, dst, etype=None, hop=0):
    n = len(seed)
    hdr = b"TGEB" + struct.pack("<III", 1, n, 0) + struct.pack("<Q", 0) + b"\0" * 8
    etype = np.full(n, 0, dtype="<u2") if etype is None else np.asarray(etype, dtype="<u2")
    return (hdr + np.asarray(seed, dtype="<u8").tobytes() + np.asarray(src, dtype="<u8").tobytes()
            + np.asarray(dst, dtype="<u8").tobytes() + etype.tobytes() + np.full(n, hop, dtype="u1").tobytes())


def encode_vids(vids):
    return np.asarray(vids, dtype="<u8").tobytes()


class Scripted(pbg.SamplingServicer):
    """blocks: the SampleBlocks to stream, or a grpc.StatusCode to fail
    with (optionally only for the first N calls). Every call is recorded."""

    def __init__(self):
        self.blocks = []
        self.fail = None          # (StatusCode, message, times) or None
        self.refresh_ts = 100
        self.rows = {}            # group -> {vid: np.ndarray row}
        self.origins = {}         # vid -> (partition_id, snapshot_ts); default (1, 100)
        self.deltas = []          # GraphDeltas SubscribeDeltas streams
        self.delta_fail = None    # (StatusCode, message): abort after the deltas
        self.delta_hold = None    # threading.Event: after the deltas, block until set (or cancelled)
        self.calls = []

    def SampleNeighbors(self, request, context):
        self.calls.append(("sample", request))
        if self.fail:
            code, msg, times = self.fail
            self.fail = (code, msg, times - 1) if times > 1 else None
            context.abort(code, msg)
        for b in self.blocks:
            yield b

    def RefreshSnapshot(self, request, context):
        self.calls.append(("refresh", request.partition_id))
        return pb.RefreshResponse(snapshot_ts=self.refresh_ts, rebuilt=True)

    def GetFeatures(self, request, context):
        self.calls.append(("features", request.group, list(np.frombuffer(request.vids, dtype="<u8"))))
        vids = np.frombuffer(request.vids, dtype="<u8")
        if request.group not in self.rows:
            context.abort(grpc.StatusCode.NOT_FOUND, f"no such feature group {request.group!r}")
        by_origin = {}
        for v in vids:
            if v in self.rows[request.group]:
                by_origin.setdefault(self.origins.get(int(v), (1, 100)), []).append(v)
        for (pid, ts), present in by_origin.items():
            rows = np.stack([self.rows[request.group][v] for v in present])
            yield pb.FeatureBlock(tensor=rows.tobytes(), dtype=pb.FP32 if rows.dtype == np.float32 else pb.FP16,
                                  rows=len(present), dims=rows.shape[1], vids=encode_vids(present),
                                  partition_id=pid, snapshot_ts=ts)

    def SubscribeDeltas(self, request, context):
        self.calls.append(("subscribe", request))
        for d in self.deltas:
            yield d
        if self.delta_hold is not None:
            while context.is_active() and not self.delta_hold.wait(0.05):
                pass
        if self.delta_fail:
            context.abort(*self.delta_fail)


def start(servicer):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pbg.add_SamplingServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, f"127.0.0.1:{port}"

import time
from collections import Counter

import grpc
import numpy as np
import pytest
import torch

pytest.importorskip("torch_geometric")

from tests.fake_server import encode_vids  # noqa: E402
from triegraph import Client  # noqa: E402
from triegraph.cache import CacheFollower, FeatureCache  # noqa: E402
from triegraph.rpc import sampling_pb2 as pb  # noqa: E402

DIMS = 2


def fetch(vids):
    vids = torch.as_tensor(vids, dtype=torch.int64)
    return vids, torch.stack([torch.full((DIMS,), float(v)) for v in vids])


def changed(vid, ts):
    rows = np.full((1, DIMS), 99.0, dtype="<f4")
    return pb.GraphDelta(ts=ts, partition_id=1, closed_ts=ts,
                         features=[pb.FeatureDelta(group="emb", dtype=pb.FP32, dims=DIMS,
                                                   vids=encode_vids([vid]), rows=rows.tobytes())])


def until(cond, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def follow(fake, deltas, fail=None):
    s, addr = fake
    s.deltas, s.delta_fail = deltas, fail
    client = Client(addr)
    cache = FeatureCache(4, DIMS, group="emb")
    cache.admit(Counter({1: 3, 2: 2, 3: 1}), fetch, at=100)
    f = CacheFollower(client, cache, since_ts=100, reconnect_wait=0.05)
    f.start()
    return s, client, cache, f


def test_a_change_to_a_cached_row_evicts_it_and_the_watermark_follows(fake):
    s, client, cache, f = follow(fake, [changed(1, 105), pb.GraphDelta(watermark=106)])
    try:
        assert until(lambda: cache.stats()["watermark"] == 106)
        assert cache.vids() == [2, 3]
        sub = [r for k, r in s.calls if k == "subscribe"][0]
        assert sub.since_ts == 100 and list(sub.feature_groups) == ["emb"]
    finally:
        f.stop()
        client.close()


def test_a_broken_stream_freezes_the_watermark_and_resumes_from_the_resume_point(fake):
    s, client, cache, f = follow(fake, [pb.GraphDelta(watermark=110)],
                                 fail=(grpc.StatusCode.UNAVAILABLE, "gone"))
    try:
        assert until(lambda: f.error is not None)
        assert until(lambda: len([1 for k, _ in s.calls if k == "subscribe"]) >= 2)
        subs = [r for k, r in s.calls if k == "subscribe"]
        assert subs[1].since_ts == 110
        assert cache.stats()["watermark"] == 110
        _, hit = cache.lookup(torch.tensor([1, 2]), at_least=120, wait=0)
        assert not hit.any()
    finally:
        f.stop()
        client.close()


def test_a_resync_is_marked_done_once_its_range_is_evicted(fake):
    resync = pb.GraphDelta(ts=107, partition_id=1, resync=True, snapshot_ts=104,
                           range=pb.VidRange(lo=2, hi=3))
    s, client, cache, f = follow(fake, [resync, pb.GraphDelta(watermark=108)])
    try:
        assert until(lambda: cache.stats()["watermark"] == 108)
        assert cache.vids() == [1, 3]
        assert f.resume.pending() == []
    finally:
        f.stop()
        client.close()


def test_stop_joins_the_thread(fake):
    _, client, _, f = follow(fake, [])
    assert f.stop() is True
    assert not f.alive()
    client.close()


def test_stop_interrupts_a_stream_that_is_waiting_on_the_server(fake):
    import threading
    s, _ = fake
    s.delta_hold = threading.Event()
    _, client, cache, f = follow(fake, [pb.GraphDelta(watermark=105)])
    try:
        assert until(lambda: cache.stats()["watermark"] == 105)
        t0 = time.time()
        f.stop(timeout=3)
        assert not f.alive()
        assert time.time() - t0 < 1.0
    finally:
        s.delta_hold.set()
        client.close()


def test_a_delta_that_fails_to_apply_is_not_counted_as_resumed_past(fake):
    s, addr = fake
    s.deltas = [changed(1, 105), pb.GraphDelta(watermark=106)]
    client = Client(addr)
    cache = FeatureCache(4, DIMS, group="emb")
    cache.admit(Counter({1: 3, 2: 2}), fetch, at=100)
    real, failed = cache.apply, []

    def flaky(d):
        if d.watermark == 106 and not failed:
            failed.append(d)
            raise RuntimeError("device error")
        real(d)
    cache.apply = flaky
    f = CacheFollower(client, cache, since_ts=100, reconnect_wait=0.05).start()
    try:
        assert until(lambda: len([1 for k, _ in s.calls if k == "subscribe"]) >= 2)
        subs = [r for k, r in s.calls if k == "subscribe"]
        assert subs[1].since_ts == 100  # not 106: that delta never applied
    finally:
        f.stop()
        client.close()

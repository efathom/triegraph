import numpy as np
import pytest
import torch

from tests.fake_server import encode_edges, encode_vids
from triegraph import Client, ConcurrentSample, QuotaExceeded
from triegraph.rpc import sampling_pb2 as pb


def two_hops():
    return [
        pb.SampleBlock(hop=0, edges=encode_edges([1, 1, 2], [1, 1, 2], [11, 12, 21], [3, 3, 3], 0),
                       frontier=encode_vids([1, 2]),
                       snapshots=[pb.PartitionSnapshot(partition_id=1, snapshot_ts=100)]),
        pb.SampleBlock(hop=1, edges=encode_edges([1, 1], [11, 12], [111, 121], [3, 3], 1),
                       frontier=encode_vids([11, 12, 21]), unrouted=1,
                       snapshots=[pb.PartitionSnapshot(partition_id=1, snapshot_ts=100)]),
    ]


def test_sample_yields_edge_tensor_views(fake):
    servicer, addr = fake
    servicer.blocks = two_hops()
    c = Client(addr)
    hops = list(c.sample([1, 2], [2, 1], etypes=[3], seed=5))
    assert [h.hop for h in hops] == [0, 1]
    h0 = hops[0]
    assert h0.src.dtype == torch.int64 and h0.src.tolist() == [1, 1, 2]
    assert h0.dst.tolist() == [11, 12, 21] and h0.seed.tolist() == [1, 1, 2]
    assert h0.etype.dtype == torch.int16 and h0.etype.tolist() == [3, 3, 3]
    assert h0.frontier.tolist() == [1, 2] and h0.snapshots == {1: 100} and h0.unrouted == 0
    assert hops[1].unrouted == 1 and hops[1].features == {}
    # The request carried what was asked.
    kind, req = servicer.calls[0]
    assert kind == "sample" and list(req.seeds) == [1, 2] and list(req.fanout) == [2, 1]
    assert list(req.etypes) == [3] and req.seed == 5 and req.policy == pb.UNIFORM
    c.close()


def test_policy_names_and_sample_all(fake):
    servicer, addr = fake
    servicer.blocks = two_hops()
    c = Client(addr)
    hops = c.sample_all([1], [2, 1], policy="ppr", with_replacement=True)
    assert len(hops) == 2
    assert servicer.calls[-1][1].policy == pb.PPR_BIASED and servicer.calls[-1][1].with_replacement
    with pytest.raises(ValueError):
        list(c.sample([1], [2], policy="random"))


def test_a_second_sample_while_one_is_open_is_refused(fake):
    servicer, addr = fake
    servicer.blocks = two_hops()
    c = Client(addr)
    gen = c.sample([1], [2, 1])
    next(gen)
    with pytest.raises(ConcurrentSample):
        next(c.sample([1], [2]))
    gen.close()
    assert len(list(c.sample([1], [2, 1]))) == 2  # closed: allowed again


def test_refresh_and_features(fake):
    servicer, addr = fake
    servicer.rows["emb"] = {5: np.array([5.0, 2.5], dtype="<f4"), 6: np.array([6.0, 3.0], dtype="<f4")}
    c = Client(addr)
    r = c.refresh(1)
    assert (r.snapshot_ts, r.rebuilt) == (100, True) and servicer.calls[-1] == ("refresh", 1)
    vids, rows = c.features("emb", [6, 5, 7])
    assert vids.tolist() == [6, 5] and rows.tolist() == [[6.0, 3.0], [5.0, 2.5]]


def test_server_status_becomes_a_typed_error(fake):
    import grpc
    servicer, addr = fake
    servicer.fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, "sampling: request exceeds the node's draw quota", 1)
    c = Client(addr)
    with pytest.raises(QuotaExceeded):
        list(c.sample([1], [2]))

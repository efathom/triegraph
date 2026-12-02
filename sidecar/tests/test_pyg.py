import numpy as np
import pytest
import torch

pytest.importorskip("torch_geometric")

from tests.fake_server import encode_edges, encode_vids  # noqa: E402
from triegraph import Client  # noqa: E402
from triegraph.pyg import Batches, build_batch  # noqa: E402
from triegraph.rpc import sampling_pb2 as pb  # noqa: E402

DIMS = 4


def row(v):
    return np.arange(DIMS, dtype=np.float32) + 10 * v


def graph(fake, *, missing=(), unrouted=(0, 0)):
    """Seeds 1 and 4. Hop 0: 1->2, 1->3, 4->2. Hop 1 (frontier 2, 3): 2->1, 2->5.
    Vertex 1 is a seed and a hop-1 neighbour; 2 is reached twice."""
    s, _ = fake
    s.blocks = [
        pb.SampleBlock(hop=0, edges=encode_edges([1, 1, 4], [1, 1, 4], [2, 3, 2], [3, 3, 3], 0),
                       frontier=encode_vids([1, 4]), unrouted=unrouted[0],
                       snapshots=[pb.PartitionSnapshot(partition_id=1, snapshot_ts=100)]),
        pb.SampleBlock(hop=1, edges=encode_edges([1, 1], [2, 2], [1, 5], [3, 3], 1),
                       frontier=encode_vids([2, 3]), unrouted=unrouted[1],
                       snapshots=[pb.PartitionSnapshot(partition_id=1, snapshot_ts=105)]),
    ]
    s.rows = {"emb": {np.uint64(v): row(v) for v in (1, 2, 3, 4, 5) if v not in missing}}


def batch(fake, seeds=(1, 4), **kw):
    _, addr = fake
    with Client(addr) as c:
        hops = c.sample_all(list(seeds), [2, 2], groups=["emb"])
        return build_batch(hops, list(seeds), group="emb", dims=DIMS,
                           fetch=lambda vids: c.features("emb", vids)[:2], **kw)


def test_nodes_are_seeds_first_then_each_hops_new_vertices_once(fake):
    graph(fake)
    b = batch(fake)
    assert b.n_id.tolist() == [1, 4, 2, 3, 5]
    assert b.batch_size == 2
    assert list(b.num_sampled_nodes) == [2, 2, 1]
    assert list(b.num_sampled_edges) == [3, 2]
    assert b.snapshot_ts == 105


def test_edges_point_from_the_neighbour_to_the_node_it_was_sampled_for(fake):
    graph(fake)
    b = batch(fake)
    nid = b.n_id.tolist()
    got = [(nid[s], nid[d]) for s, d in b.edge_index.t().tolist()]
    assert got == [(2, 1), (3, 1), (2, 4), (1, 2), (5, 2)]


def test_rows_follow_n_id_including_vertices_only_the_fetch_holds(fake):
    graph(fake)
    b = batch(fake)
    for i, v in enumerate(b.n_id.tolist()):
        assert torch.equal(b.x[i], torch.from_numpy(row(v))), v
    assert b.missing_rows == 0
    b.x[0, 0] = -1  # a fresh tensor, not a read-only view


def test_a_vertex_with_no_row_is_zero_filled_and_counted(fake):
    graph(fake, missing=(5,))
    b = batch(fake)
    assert b.n_id.tolist()[-1] == 5
    assert torch.equal(b.x[-1], torch.zeros(DIMS))
    assert b.missing_rows == 1


def test_unrouted_vertices_are_counted(fake):
    graph(fake, unrouted=(1, 2))
    assert batch(fake).unrouted == 3


def test_duplicate_seeds_collapse(fake):
    graph(fake)
    b = batch(fake, seeds=(1, 1, 4))
    assert b.batch_size == 2
    assert b.n_id.tolist()[:2] == [1, 4]


def test_labels_follow_the_distinct_seeds(fake):
    graph(fake)
    b = batch(fake, seeds=(4, 1, 4), labels={1: 7, 4: 9})
    assert b.y.tolist() == [9, 7]


def test_a_stock_graphsage_runs_on_the_batch_with_trim_to_layer(fake):
    from torch_geometric.nn import GraphSAGE
    graph(fake)
    b = batch(fake)
    torch.manual_seed(0)
    model = GraphSAGE(DIMS, 16, num_layers=2)
    out = model(b.x, b.edge_index, num_sampled_nodes_per_hop=list(b.num_sampled_nodes),
                num_sampled_edges_per_hop=list(b.num_sampled_edges))
    assert out[: b.batch_size].shape == (2, 16)


def test_batches_samples_each_slice_with_its_own_rng_seed(fake):
    graph(fake)
    s, addr = fake
    with Client(addr) as c:
        got = list(Batches(c, [1, 4, 1, 4], [2, 2], batch_size=2, group="emb", dims=DIMS, rng_seed=40))
    assert len(got) == 2
    seeds = [r.seed for kind, r in [x for x in s.calls if x[0] == "sample"]]
    assert seeds == [40, 41]


def test_a_seed_at_or_above_2_63_is_taken_as_the_int64_view_hops_use():
    from triegraph.pyg import structure
    big = (1 << 63) + 5
    n_id = structure([], [big, big - (1 << 64)])[0]
    assert n_id.tolist() == [big - (1 << 64)]  # one vertex, in the int64 view

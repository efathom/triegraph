import numpy as np
import pytest
import torch

pytest.importorskip("torch_geometric")

from tests.test_pyg import DIMS, graph, row  # noqa: E402
from triegraph import Client  # noqa: E402
from triegraph.cache import FeatureCache, count_pass  # noqa: E402
from triegraph.deltas import Delta, FeatureRows  # noqa: E402
from triegraph.pyg import Batches  # noqa: E402

SEEDS = [1, 4] * 20


def train(client, cache, steps=20):
    from torch_geometric.nn import GraphSAGE
    torch.manual_seed(0)
    model = GraphSAGE(DIMS, 8, num_layers=2, out_channels=3)
    opt = torch.optim.SGD(model.parameters(), lr=0.1)
    labels = {1: 0, 4: 2}
    losses, hits = [], 0
    for i, b in enumerate(Batches(client, SEEDS, [2, 2], batch_size=2, group="emb", dims=DIMS,
                                  rng_seed=3, labels=labels, cache=cache)):
        if i == steps:
            break
        opt.zero_grad()
        out = model(b.x, b.edge_index, num_sampled_nodes_per_hop=b.num_sampled_nodes,
                    num_sampled_edges_per_hop=b.num_sampled_edges)[: b.batch_size]
        loss = torch.nn.functional.cross_entropy(out, b.y)
        loss.backward()
        opt.step()
        losses.append(loss.item())
        hits += b.cache_hits
    return losses, [p.detach().clone() for p in model.parameters()], hits


def admitted(client, capacity=3):
    cache = FeatureCache(capacity, DIMS, group="emb")
    counts = count_pass(client, SEEDS, [2, 2], batch_size=2, rng_seed=3)
    cache.admit(counts, lambda v: client.features("emb", v)[:2], at=105)
    return cache


def test_training_through_the_cache_is_identical_to_training_without_it(fake):
    graph(fake)
    _, addr = fake
    with Client(addr) as c:
        plain, p_params, p_hits = train(c, None)
        cached, c_params, c_hits = train(c, admitted(c))
    assert plain == cached
    assert all(torch.equal(a, b) for a, b in zip(p_params, c_params))
    assert p_hits == 0 and c_hits > 0


def test_a_row_changed_after_admission_is_served_fresh(fake):
    graph(fake)
    s, addr = fake
    with Client(addr) as c:
        cache = admitted(c, capacity=5)
        assert 2 in cache.vids()
        new = torch.from_numpy(row(2) + 500)
        s.rows["emb"][np.uint64(2)] = new.numpy()
        cache.apply(Delta(ts=106, partition=1, closed_ts=106, inserted=None, deleted=None,
                          features={"emb": [FeatureRows("emb", torch.tensor([2]), new[None])]},
                          watermark=106))
        b = next(iter(Batches(c, [1, 4], [2, 2], batch_size=2, group="emb", dims=DIMS, rng_seed=3, cache=cache)))
    i = b.n_id.tolist().index(2)
    assert torch.equal(b.x[i], new)
    assert b.cache_hits == len(b.n_id) - 1

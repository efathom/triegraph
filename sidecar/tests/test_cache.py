import threading
from collections import Counter

import numpy as np
import pytest
import torch

pytest.importorskip("torch_geometric")

from triegraph.cache import FeatureCache  # noqa: E402
from triegraph.deltas import Delta, FeatureRows  # noqa: E402

DIMS = 3


def row(v, gen=0):
    return torch.arange(DIMS, dtype=torch.float32) + 10 * v + 1000 * gen


def fetch(vids):
    vids = torch.as_tensor(vids, dtype=torch.int64)
    keep = vids[vids != 99]  # 99 has no row
    return keep, torch.stack([row(int(v)) for v in keep]) if len(keep) else torch.empty(0, DIMS)


def cache(capacity=3, at=100):
    c = FeatureCache(capacity, DIMS, group="emb")
    c.admit(Counter({1: 5, 2: 5, 3: 4, 4: 1, 99: 9}), fetch, at=at)
    return c


def delta(*, ts=110, watermark=None, sets=(), deletes=(), group="emb", resync=False, rng=None, snap=0):
    feats = {}
    if sets:
        feats[group] = [FeatureRows(group, torch.tensor(list(sets), dtype=torch.int64),
                                    torch.stack([row(v, 1) for v in sets]))]
    dels = {group: torch.tensor(list(deletes), dtype=torch.int64)} if deletes else {}
    return Delta(ts=ts, partition=1, closed_ts=ts, inserted=None, deleted=None, features=feats,
                 feature_deletes=dels, watermark=watermark, resync=resync, range=rng, snapshot_ts=snap)


def test_admission_takes_the_most_frequent_with_rows_ties_by_smaller_vid():
    c = cache()
    # 99 is most frequent but has no row; 1 and 2 tie at 5, 3 has 4.
    assert sorted(c.vids()) == [1, 2, 3]
    assert c.stats()["watermark"] == 100


def test_lookup_returns_hits_and_a_mask():
    c = cache()
    rows, hit = c.lookup(torch.tensor([3, 4, 1]), at_least=100)
    assert hit.tolist() == [True, False, True]
    assert torch.equal(rows[0], row(3)) and torch.equal(rows[2], row(1))
    assert torch.equal(rows[1], torch.zeros(DIMS))
    assert c.stats()["hits"] == 2 and c.stats()["misses"] == 1


def test_a_changed_or_deleted_row_is_evicted():
    c = cache()
    c.apply(delta(sets=[1], deletes=[2]))
    assert sorted(c.vids()) == [3]
    assert c.stats()["evictions"] == 2


def test_a_delta_for_another_group_or_an_uncached_vid_changes_nothing():
    c = cache()
    c.apply(delta(sets=[1], group="other"))
    c.apply(delta(sets=[42], deletes=[43]))
    assert sorted(c.vids()) == [1, 2, 3]


def test_the_watermark_moves_only_with_a_merged_watermark():
    c = cache()
    c.apply(delta(ts=120))
    assert c.stats()["watermark"] == 100
    c.apply(delta(ts=120, watermark=118))
    assert c.stats()["watermark"] == 118


def test_a_range_resync_evicts_that_range_only():
    c = cache()
    c.apply(delta(resync=True, rng=(2, 3), snap=105))
    assert sorted(c.vids()) == [1, 3]
    c.apply(delta(resync=True, rng=(3, 0), snap=105))  # hi 0: to the end
    assert sorted(c.vids()) == [1]
    assert c.stats()["resyncs"] == 2


def test_a_floorless_resync_empties_the_cache():
    c = cache()
    c.apply(delta(resync=True, rng=(2, 3), snap=0))
    assert c.vids() == []


def test_a_sample_ahead_of_the_watermark_gets_no_hits():
    c = cache()
    rows, hit = c.lookup(torch.tensor([1, 2]), at_least=101, wait=0)
    assert not hit.any()


def test_a_waiting_lookup_is_released_when_the_watermark_catches_up():
    c = cache()
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("hit", c.lookup(torch.tensor([1]), at_least=110, wait=5)[1]))
    t.start()
    c.apply(delta(ts=111, watermark=111))
    t.join(5)
    assert out["hit"].tolist() == [True]


def test_evicted_slots_are_reused_by_the_next_admission():
    c = cache()
    c.apply(delta(deletes=[1, 2, 3]))
    assert c.admit(Counter({4: 1, 5: 1}), fetch, at=120) == 2
    rows, hit = c.lookup(torch.tensor([4, 5]), at_least=120)
    assert hit.all() and torch.equal(rows[1], row(5))
    assert np.isclose(c.stats()["watermark"], 120)


def test_count_pass_counts_seeds_and_neighbours_with_the_batches_rng_seeds(fake):
    from tests.fake_server import encode_edges, encode_vids
    from triegraph import Client
    from triegraph.cache import count_pass
    from triegraph.rpc import sampling_pb2 as pb
    s, addr = fake
    s.blocks = [pb.SampleBlock(hop=0, edges=encode_edges([1, 1], [1, 1], [2, 3], [0, 0], 0), frontier=encode_vids([1]))]
    with Client(addr) as c:
        got = count_pass(c, [1, 4], [2], batch_size=1, rng_seed=7)
    assert got == Counter({1: 1, 4: 1, 2: 2, 3: 2})
    assert [r.seed for k, r in s.calls if k == "sample"] == [7, 8]

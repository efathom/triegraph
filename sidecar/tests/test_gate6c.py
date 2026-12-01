import gzip

import numpy as np
import pytest
import torch

pytest.importorskip("torch_geometric")

from tests.test_pyg import DIMS, graph, row  # noqa: E402
from triegraph import Client  # noqa: E402
from triegraph.gate6c import check_batches, read_labels, row_hash, stale_rows  # noqa: E402


class Skewed(Client):
    """A client whose fresh read of the whole batch disagrees with what the
    sample delivered for vid 3 (only that read asks for 3 and 5 together)."""

    def features(self, group, vids):
        v, r, o = super().features(group, vids)
        if {3, 5} <= set(torch.as_tensor(vids).tolist()):
            r = r.clone()
            r[v == 3] += 1
        return v, r, o


def test_the_batch_check_passes_on_a_consistent_graph(fake):
    graph(fake)
    with Client(fake[1]) as c:
        ok, detail = check_batches(c, [1, 4], [2, 2], group="emb", dims=DIMS, batches=1, batch_size=2, rng_seed=1)
    assert ok, detail


def test_the_batch_check_catches_a_row_that_differs_from_a_fresh_read(fake):
    graph(fake)
    with Skewed(fake[1]) as c:
        ok, detail = check_batches(c, [1, 4], [2, 2], group="emb", dims=DIMS, batches=1, batch_size=2, rng_seed=1)
    assert not ok and "3" in detail


def h(v):
    return row_hash(torch.full((DIMS,), float(v)))


LOG = [(7, 100, h(1)), (7, 200, h(2)), (8, 150, h(3))]


def test_a_row_equal_to_the_latest_write_at_its_position_is_fresh():
    assert stale_rows([(7, 199, h(1)), (7, 200, h(2)), (7, 500, h(2))], LOG) == []


def test_a_row_older_than_the_latest_write_at_its_position_is_stale():
    assert stale_rows([(7, 250, h(1))], LOG) == [(7, 250, h(1), h(2))]


def test_a_row_newer_than_its_position_is_flagged():
    # position 120 is before 8's write at 150, yet the row is that write
    assert stale_rows([(8, 120, h(3))], LOG) == [(8, 120, h(3), None)]


def test_an_unwritten_row_is_the_loaded_one():
    assert stale_rows([(9, 300, h(5)), (8, 120, h(4))], LOG) == []


def test_labels_are_keyed_by_ogb_id_plus_one(tmp_path):
    p = tmp_path / "node-label.csv.gz"
    with gzip.open(p, "wt") as f:
        f.write("4\n0\n46\n")
    assert read_labels(p) == {1: 4, 2: 0, 3: 46}


def test_row_hash_is_sha256_of_little_endian_float32():
    import hashlib
    r = np.array([1.5, -2.0], dtype="<f4")
    assert row_hash(torch.from_numpy(r)) == hashlib.sha256(r.tobytes()).hexdigest()
    assert row_hash(torch.from_numpy(row(1))) == hashlib.sha256(row(1).astype("<f4").tobytes()).hexdigest()


def test_refresh_retries_while_the_server_is_still_building():
    from triegraph.errors import Unavailable
    from triegraph.gate6c import refresh_until_done

    class Slow:
        calls = 0

        def refresh(self, pid):
            Slow.calls += 1
            if Slow.calls < 3:
                raise Unavailable("context deadline exceeded")
            return type("R", (), {"snapshot_ts": 42})()

    assert refresh_until_done(Slow(), 1, pause=0) == 42
    assert Slow.calls == 3


def test_coherence_needs_a_resync_and_cache_hits_to_pass():
    from triegraph.gate6c import coherence_verdict
    ok = dict(stale=[], resyncs=1, hits=10, emptied=True, evictions=5)
    assert coherence_verdict(**ok)
    assert not coherence_verdict(**{**ok, "hits": 0})  # only fresh reads were checked
    assert not coherence_verdict(**{**ok, "resyncs": 0})
    assert not coherence_verdict(**{**ok, "emptied": False})  # the resync was not handled
    assert not coherence_verdict(**{**ok, "evictions": 0})  # no write reached the cache
    assert not coherence_verdict(**{**ok, "stale": [(1, 2, "a", "b")]})

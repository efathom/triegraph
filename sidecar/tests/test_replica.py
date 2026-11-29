import torch

from triegraph.deltas import Delta, Edges, FeatureRows
from triegraph.replica import OrderGuard, Replica


def _edges(src, dst, etype=3):
    return Edges(torch.tensor(src, dtype=torch.int64), torch.tensor(dst, dtype=torch.int64),
                 torch.full((len(src),), etype, dtype=torch.int16))


def _rows(group, vids, rows):
    return [FeatureRows(group, torch.tensor(vids, dtype=torch.int64), torch.tensor(rows, dtype=torch.float32))]


def _delta(ts, inserted=None, deleted=None, rows=None, deletes=None, partition=1):
    return Delta(ts=ts, partition=partition, closed_ts=ts, inserted=inserted, deleted=deleted,
                 features={"emb": rows} if rows else {},
                 feature_deletes={"emb": torch.tensor(deletes, dtype=torch.int64)} if deletes else {})


def _workload():
    return [
        _delta(10, inserted=_edges([1, 2, 3], [5, 6, 7]), rows=_rows("emb", [1, 2], [[1.0, 2.0], [3.0, 4.0]])),
        _delta(11, deleted=_edges([2], [6]), deletes=[2]),
        _delta(12, inserted=_edges([2], [6]), rows=_rows("emb", [1], [[9.0, 9.0]])),
        _delta(13, deleted=_edges([3], [7])),
    ]


def test_apply_is_idempotent_at_the_same_ts():
    once, twice = Replica(groups=["emb"]), Replica(groups=["emb"])
    for d in _workload():
        once.apply(d)
        twice.apply(d)
        twice.apply(d)  # a resumed stream re-delivers what it already sent
    # Re-delivery after later changes (resuming from an older watermark)
    # must not resurrect what those changes removed.
    for d in _workload()[:2]:
        twice.apply(d)
    assert once.digest() == twice.digest()
    assert once.edge_set() == {(1, 5, 3), (2, 6, 3)}
    assert once.row_set("emb") == {1: torch.tensor([9.0, 9.0]).numpy().tobytes()}


def test_resync_replaces_the_partition_range():
    r = Replica(groups=["emb"])
    r.apply(_delta(10, inserted=_edges([100, 150, 300], [1, 2, 3]), rows=_rows("emb", [100, 150, 300], [[1.0]] * 3)))
    # A change after the re-read's snapshot that the stream already
    # delivered: the re-read is older and must not undo it.
    r.apply(_delta(30, inserted=_edges([160], [9]), rows=_rows("emb", [160], [[6.0]])))
    # Re-read [100, 200) at snapshot 20: vertex 100 lost its edge and row,
    # 150 kept its edge and has a new row, 120 gained an edge.
    at = {v: 20 for v in (100, 120, 150, 160)}
    r.load_snapshot(at, edges=[(150, 2, 3), (120, 4, 3)], rows={"emb": {150: torch.tensor([5.0]).numpy().tobytes()}})
    assert r.edge_set() == {(150, 2, 3), (120, 4, 3), (160, 9, 3), (300, 3, 3)}
    assert set(r.row_set("emb")) == {150, 160, 300}
    assert r.row_set("emb")[150] == torch.tensor([5.0]).numpy().tobytes()
    # A delta the stream re-sends from before the snapshot changes nothing.
    before = r.digest()
    r.apply(_delta(15, inserted=_edges([100], [1]), rows=_rows("emb", [100], [[1.0]])))
    assert r.digest() == before
    # One after it applies.
    r.apply(_delta(25, deleted=_edges([150], [2])))
    assert (150, 2, 3) not in r.edge_set()


def test_digest_is_order_independent():
    ds = _workload()
    a, b = Replica(groups=["emb"]), Replica(groups=["emb"])
    for d in ds:
        a.apply(d)
    for d in reversed(ds):
        b.apply(d)
    assert a.digest() == b.digest()
    # And it is a function of the content alone: a replica built from the
    # same live set by a snapshot load agrees.
    c = Replica(groups=["emb"])
    c.load_snapshot({1: 50, 2: 50, 3: 50}, edges=sorted(a.edge_set(), reverse=True), rows={"emb": a.row_set("emb")})
    assert c.digest() == a.digest()
    assert a.digest() != Replica(groups=["emb"]).digest()


def test_checkpoint_round_trips():
    r = Replica(groups=["emb"])
    for d in _workload():
        r.apply(d)
    back = Replica.from_json(r.to_json())
    assert back.digest() == r.digest()
    # Tombstones survive too: an old re-delivered insert stays dead.
    back.apply(_delta(10, inserted=_edges([3], [7])))
    assert back.digest() == r.digest()


def test_order_guard_flags_a_partition_going_back_in_time():
    g = OrderGuard()
    g.begin(5)
    ins = _edges([1], [2])
    for d in [_delta(4, inserted=ins),               # re-delivered: at or below since
              _delta(10, inserted=ins), _delta(10, inserted=ins),  # one commit in two chunks
              _delta(8, inserted=ins, partition=2),  # another partition's clock
              Delta(ts=9, partition=1, closed_ts=9, inserted=None, deleted=None),  # no content
              _delta(12, inserted=ins)]:
        g.see(d)
    assert g.violations == []
    g.see(_delta(11, inserted=ins))
    assert g.violations == [[1, 12, 11]]
    # A new subscription starts a new window.
    g.begin(20)
    g.see(_delta(15, inserted=ins))
    g.see(_delta(21, inserted=ins))
    assert g.violations == [[1, 12, 11]]


def test_order_guard_restarts_a_partition_clock_at_a_resync():
    g = OrderGuard()
    g.begin(0)
    ins = _edges([1], [2])
    g.see(_delta(30, inserted=ins))
    resync = _delta(25, partition=1)
    resync.resync = True
    g.see(resync)
    # After a resync the stream may re-send the partition's older changes.
    g.see(_delta(20, inserted=ins))
    assert g.violations == []
    g.see(_delta(19, inserted=ins))
    assert g.violations == [[1, 20, 19]]

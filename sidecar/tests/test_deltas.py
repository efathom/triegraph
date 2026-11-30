import grpc
import numpy as np
import pytest

from tests.fake_server import encode_edges, encode_vids
from triegraph import Client, ResumePoint, Unavailable
from triegraph.rpc import sampling_pb2 as pb


def test_subscribe_decodes_edges_features_and_watermark(fake):
    servicer, addr = fake
    rows = np.array([[1.0, 2.0], [3.0, 4.0]], dtype="<f4")
    servicer.deltas = [
        pb.GraphDelta(ts=10, partition_id=3, closed_ts=12,
                      inserted=encode_edges([1, 2], [1, 2], [5, 6], [4, 4]),
                      deleted=encode_edges([7], [7], [8], [4]),
                      features=[pb.FeatureDelta(group="emb", dtype=pb.FP32, dims=2, vids=encode_vids([1, 2]),
                                                rows=rows.tobytes(), deleted=encode_vids([9]))]),
        pb.GraphDelta(watermark=12),
    ]
    c = Client(addr)
    ds = list(c.subscribe(5, partitions=[3], groups=["emb"]))
    kind, req = servicer.calls[-1]
    assert kind == "subscribe" and req.since_ts == 5 and list(req.partition_ids) == [3]
    assert list(req.feature_groups) == ["emb"] and not req.local
    d = ds[0]
    assert (d.ts, d.partition, d.closed_ts) == (10, 3, 12) and d.watermark is None and not d.resync
    assert d.inserted.src.tolist() == [1, 2] and d.inserted.dst.tolist() == [5, 6]
    assert d.inserted.etype.tolist() == [4, 4] and d.deleted.dst.tolist() == [8]
    [f] = d.features["emb"]
    assert f.group == "emb" and f.vids.tolist() == [1, 2] and f.rows.tolist() == rows.tolist()
    assert d.feature_deletes["emb"].tolist() == [9]
    assert d.range is None and d.topology is None
    assert ds[1].watermark == 12 and ds[1].inserted is None


def test_resync_exposes_range_and_snapshot(fake):
    servicer, addr = fake
    servicer.deltas = [pb.GraphDelta(ts=20, partition_id=4, resync=True, snapshot_ts=15,
                                     range=pb.VidRange(lo=100, hi=200))]
    d = next(Client(addr).subscribe(1))
    assert d.resync and d.snapshot_ts == 15 and d.range == (100, 200) and d.partition == 4


def test_topology_event_is_surfaced(fake):
    servicer, addr = fake
    servicer.deltas = [pb.GraphDelta(ts=30, partition_id=1,
                                     topology=pb.TopologyEvent(kind=pb.TopologyEvent.SPLIT, other=2, at=500)),
                       pb.GraphDelta(ts=31, partition_id=2,
                                     topology=pb.TopologyEvent(kind=pb.TopologyEvent.MERGED_INTO, other=1))]
    ds = list(Client(addr).subscribe(1))
    assert ds[0].topology == ("split", 2, 500) and ds[1].topology == ("merged_into", 1, 0)


def test_broken_stream_raises_typed_error(fake):
    servicer, addr = fake
    servicer.deltas = [pb.GraphDelta(watermark=1)]
    servicer.delta_fail = (grpc.StatusCode.UNAVAILABLE, "node going away")
    it = Client(addr).subscribe(0)
    assert next(it).watermark == 1
    with pytest.raises(Unavailable):
        next(it)


def test_resume_point_tracks_watermark_and_unfinished_resyncs():
    rp = ResumePoint(since_ts=0)
    rp.observe(pb_delta(watermark=50))
    assert rp.since_ts() == 50
    rp.observe(pb_delta(ts=60, partition=4, resync=True, snapshot_ts=40, range=(100, 200)))
    assert rp.since_ts() == 40
    rp.observe(pb_delta(watermark=90))
    assert rp.since_ts() == 40            # the re-read is not done: resume below its snapshot
    rp.resync_done(partition=4)
    assert rp.since_ts() == 90
    rp.observe(pb_delta(ts=70, partition=0, resync=True, snapshot_ts=0, range=(1, 2)))
    assert rp.since_ts() == 90
    assert rp.resync_done(range=(1, 2)) == 1
    assert rp.since_ts() == 90


def test_floorless_resync_does_not_pin_since_ts():
    rp = ResumePoint(since_ts=0)
    rp.observe(pb_delta(watermark=50))
    rp.observe(pb_delta(ts=60, partition=4, resync=True, snapshot_ts=0, range=(100, 200)))
    assert rp.since_ts() == 50 and rp.pending() == [(4, (100, 200), 0)]
    assert rp.resync_done(partition=4) == 1 and rp.pending() == []


def test_resync_done_at_clears_only_resyncs_the_reread_covers():
    rp = ResumePoint()
    rp.observe(pb_delta(ts=60, partition=4, resync=True, snapshot_ts=40, range=(100, 200)))
    rp.observe(pb_delta(ts=70, partition=4, resync=True, snapshot_ts=80, range=(100, 200)))
    rp.observe(pb_delta(ts=71, partition=4, resync=True, snapshot_ts=0, range=(100, 200)))
    # A re-read at 50 covers the floor-40 and the floorless resyncs, not the one that needs 80.
    assert rp.resync_done(partition=4, at=50) == 2
    assert rp.pending() == [(4, (100, 200), 80)]
    assert rp.resync_done(partition=4, at=80) == 1 and rp.pending() == []


def test_resync_done_needs_an_argument_and_counts():
    rp = ResumePoint()
    with pytest.raises(ValueError):
        rp.resync_done()
    assert rp.resync_done(partition=3) == 0


def test_closed_ts_is_per_chunk(fake):
    servicer, addr = fake
    servicer.deltas = [pb.GraphDelta(ts=10, partition_id=1, closed_ts=9),
                       pb.GraphDelta(ts=10, partition_id=1, closed_ts=10)]
    assert [d.closed_ts for d in Client(addr).subscribe(0)] == [9, 10]


def pb_delta(**kw):
    from triegraph import Delta
    base = dict(ts=0, partition=0, closed_ts=0, inserted=None, deleted=None, features={}, watermark=None,
                resync=False, range=None, snapshot_ts=0, topology=None)
    base.update(kw)
    return Delta(**base)


def test_group_split_over_row_shapes_is_kept(fake):
    servicer, addr = fake
    a = np.array([[1.0, 2.0]], dtype="<f4")
    b = np.array([[5.0, 6.0]], dtype="<f4")
    c3 = np.array([[1.0, 2.0, 3.0]], dtype="<f4")
    servicer.deltas = [pb.GraphDelta(ts=1, partition_id=1, features=[
        pb.FeatureDelta(group="g", deleted=encode_vids([9])),  # delete-only, dims 0
        pb.FeatureDelta(group="g", dtype=pb.FP32, dims=2, vids=encode_vids([1]), rows=a.tobytes()),
        pb.FeatureDelta(group="g", dtype=pb.FP32, dims=2, vids=encode_vids([2]), rows=b.tobytes()),
        pb.FeatureDelta(group="g", dtype=pb.FP32, dims=3, vids=encode_vids([3]), rows=c3.tobytes())]),
        pb.GraphDelta(ts=2, partition_id=1, features=[pb.FeatureDelta(group="h", deleted=encode_vids([4]))])]
    d, d2 = list(Client(addr).subscribe(0))
    by = {fr.rows.shape[1]: fr for fr in d.features["g"]}
    assert sorted(by) == [2, 3] and len(d.features["g"]) == 2
    assert by[2].vids.tolist() == [1, 2] and by[2].rows.tolist() == [[1.0, 2.0], [5.0, 6.0]]
    assert by[3].vids.tolist() == [3] and by[3].rows.tolist() == [[1.0, 2.0, 3.0]]
    assert d.feature_deletes == {"g": d.feature_deletes["g"]} and d.feature_deletes["g"].tolist() == [9]
    assert d2.features == {} and d2.feature_deletes["h"].tolist() == [4]

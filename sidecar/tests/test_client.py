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
    vids, rows, _ = c.features("emb", [6, 5, 7])
    assert vids.tolist() == [6, 5] and rows.tolist() == [[6.0, 3.0], [5.0, 2.5]]


def test_server_status_becomes_a_typed_error(fake):
    import grpc
    servicer, addr = fake
    servicer.fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, "sampling: request exceeds the node's draw quota", 1)
    c = Client(addr)
    with pytest.raises(QuotaExceeded):
        list(c.sample([1], [2]))


from triegraph.arenas import GROUP_HEADER, group_path, write_group
from triegraph import FeaturesUnavailable, SnapshotStale


def block_with_ref(tmp_path, pid=1, gen=3, vids=(1, 2), missing=()):
    """A hop-0 block whose ref points at a span the test wrote into the
    group file's scratch region, the way the server gathers."""
    all_vids = np.array([1, 2, 3], dtype="<u8")
    rows = np.array([[v, v / 2] for v in all_vids], dtype="<f4")
    path = group_path(str(tmp_path), pid, "emb", gen)
    write_group(path, pid, "emb", gen, all_vids, rows)
    # Gather [vids] into the scratch region (after rows and index).
    width = 8
    scratch = GROUP_HEADER + 3 * width + 3 * 8
    span = np.array([[v, v / 2] for v in vids], dtype="<f4")
    with open(path, "r+b") as f:
        f.seek(scratch)
        f.write(span.tobytes())
    ref = pb.FeatureRef(partition_id=pid, group="emb", generation=gen, offset=scratch, length=len(vids) * width,
                        dtype=pb.FP32, rows=len(vids), dims=2, vids=encode_vids(list(vids)))
    return pb.SampleBlock(hop=0, edges=encode_edges([1, 2], [1, 2], [11, 21], [3, 3], 0),
                          frontier=encode_vids([1, 2] + list(missing)),
                          snapshots=[pb.PartitionSnapshot(partition_id=pid, snapshot_ts=100)], features=[ref])


def test_ref_becomes_a_view_over_the_mapped_file(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path)]
    c = Client(addr, features_dir=str(tmp_path))
    hop = c.sample_all([1, 2], [2], groups=["emb"])[0]
    fv = hop.features["emb"]
    assert fv.vids.tolist() == [1, 2] and fv.tensor.tolist() == [[1.0, 0.5], [2.0, 1.0]]
    assert not fv.copied and fv.partitions == {1: 3}
    g = c._group(1, "emb", 3)
    assert g.contains(fv.tensor.data_ptr())
    # materialize() copies out of the mapping.
    hop.materialize()
    assert hop.features["emb"].copied and not g.contains(hop.features["emb"].tensor.data_ptr())
    assert hop.features["emb"].tensor.tolist() == [[1.0, 0.5], [2.0, 1.0]]


def test_wrong_features_dir_fails_on_the_first_ref(fake, tmp_path):
    from triegraph import ArenaMismatch
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path)]
    bad = tmp_path / "other"
    bad.mkdir()
    with open(group_path(str(bad), 1, "emb", 3), "wb") as f:
        f.write(b"NOPE" + b"\0" * 100)
    c = Client(addr, features_dir=str(bad))
    with pytest.raises(ArenaMismatch):
        c.sample_all([1, 2], [2], groups=["emb"])


def test_missing_file_falls_back_to_get_features(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path)]
    servicer.rows["emb"] = {1: np.array([1.0, 0.5], dtype="<f4"), 2: np.array([2.0, 1.0], dtype="<f4")}
    c = Client(addr, features_dir=str(tmp_path / "nowhere"))
    fv = c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"]
    assert fv.copied and fv.tensor.tolist() == [[1.0, 0.5], [2.0, 1.0]]
    assert any(k[0] == "features" for k in servicer.calls)
    # No features_dir at all: the same fallback.
    c2 = Client(addr)
    assert c2.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"].copied


def test_fallback_keeps_vids_parallel_to_rows(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path, vids=(1, 2))]
    servicer.rows["emb"] = {2: np.array([2.0, 1.0], dtype="<f4")}
    c = Client(addr, features_dir=str(tmp_path / "nowhere"))
    fv = c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"]
    assert fv.copied
    assert fv.vids.tolist() == [2] and fv.tensor.tolist() == [[2.0, 1.0]]
    assert fv.vids.shape[0] == fv.tensor.shape[0]


def test_frontier_vertices_without_a_ref_are_fetched(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path, missing=(9,))]
    servicer.rows["emb"] = {9: np.array([9.0, 4.5], dtype="<f4")}
    c = Client(addr, features_dir=str(tmp_path))
    fv = c.sample_all([1, 2, 9], [2], groups=["emb"])[0].features["emb"]
    assert fv.copied and fv.vids.tolist() == [1, 2, 9] and fv.tensor[2].tolist() == [9.0, 4.5]


def test_empty_ref_and_no_groups(fake, tmp_path):
    from triegraph import FeaturesUnavailable
    servicer, addr = fake
    b = block_with_ref(tmp_path)
    b.features[0].rows = 0
    b.features[0].length = 0
    b.features[0].vids = b""
    servicer.blocks = [b]
    servicer.rows["emb"] = {}
    c = Client(addr, features_dir=str(tmp_path))
    fv = c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"]
    assert tuple(fv.tensor.shape) == (0, 2) and fv.vids.shape[0] == 0 and fv.tensor.dtype == torch.float32
    # (0, dims), so it concatenates with a real hop's view.
    servicer.blocks = [block_with_ref(tmp_path)]
    real = c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"]
    assert torch.cat([fv.tensor, real.tensor]).tolist() == real.tensor.tolist()
    servicer.blocks = [b]
    # An unknown feature group -- not merely one with no rows for these
    # vids -- is an error the trainer must see, not an empty tensor.
    del servicer.rows["emb"]
    with pytest.raises(FeaturesUnavailable):
        c.sample_all([1, 2], [2], groups=["emb"])
    servicer.blocks = two_hops()
    assert c.sample_all([1, 2], [2, 1])[0].features == {}


def test_ref_not_parallel_to_its_vids_is_a_mismatch(fake, tmp_path):
    from triegraph import ArenaMismatch
    servicer, addr = fake
    c = Client(addr, features_dir=str(tmp_path))
    # rows says 1, vids lists 2: the span would pair rows with the wrong vertices.
    b = block_with_ref(tmp_path)
    b.features[0].rows = 1
    servicer.blocks = [b]
    with pytest.raises(ArenaMismatch):
        c.sample_all([1, 2], [2], groups=["emb"])
    # length says one row's bytes, rows and vids say 2.
    b = block_with_ref(tmp_path)
    b.features[0].length = 8
    servicer.blocks = [b]
    with pytest.raises(ArenaMismatch):
        c.sample_all([1, 2], [2], groups=["emb"])
    # Consistent again: fine.
    servicer.blocks = [block_with_ref(tmp_path)]
    assert c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"].vids.tolist() == [1, 2]


def test_close_releases_group_files_and_is_a_context_manager(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path)]
    with Client(addr, features_dir=str(tmp_path)) as c:
        fv = c.sample_all([1, 2], [2], groups=["emb"])[0].features["emb"]
        g = c._groups[(1, "emb")]
        assert not g._f.closed
    assert g._f.closed and c._groups == {}
    assert fv.tensor.tolist() == [[1.0, 0.5], [2.0, 1.0]]  # the view outlives the client


def test_stale_snapshot_refreshes_once_then_retries(fake):
    import grpc
    servicer, addr = fake
    servicer.blocks = two_hops()
    servicer.fail = (grpc.StatusCode.FAILED_PRECONDITION,
                     "sampling: partition 1's snapshot is at 5, older than the 9 asked; call RefreshSnapshot", 1)
    c = Client(addr)
    hops = c.sample_all([1, 2], [2, 1], ts=9)
    assert len(hops) == 2
    kinds = [k[0] for k in servicer.calls]
    assert kinds == ["sample", "refresh", "sample"] and servicer.calls[1] == ("refresh", 1)
    servicer.fail = (grpc.StatusCode.FAILED_PRECONDITION, "sampling: partition 1's snapshot is at 5, older than the 9 asked", 5)
    with pytest.raises(SnapshotStale):
        c.sample_all([1, 2], [2, 1], ts=9)


def test_a_block_over_grpc_default_4mib_is_received(fake):
    # ogbn-products' hop-1 block for 1024 seeds x [25, 10] is ~8 MB of
    # packed columns; grpc's default receive cap is 4 MiB and the server's
    # cap (spec 11.4) is 32 MiB. The client must mirror the server's.
    servicer, addr = fake
    n = 300_000  # 27 bytes per edge: ~8.1 MB
    ids = np.arange(1, n + 1, dtype=np.uint64)
    servicer.blocks = [
        pb.SampleBlock(hop=0, edges=encode_edges(ids, ids, ids + 1, np.full(n, 3), 0),
                       frontier=encode_vids([1]),
                       snapshots=[pb.PartitionSnapshot(partition_id=1, snapshot_ts=100)]),
    ]
    c = Client(addr)
    hops = list(c.sample([1], [n], etypes=[3]))
    assert len(hops) == 1 and hops[0].src.shape[0] == n
    c.close()


def test_frontier_without_ref_is_pulled_not_refused(fake, tmp_path):
    servicer, addr = fake
    servicer.blocks = [block_with_ref(tmp_path, missing=(9,))]
    servicer.rows["emb"] = {9: np.array([9.0, 4.5], dtype="<f4")}
    servicer.origins = {9: (7, 250)}  # a partition no ref names, on another node
    c = Client(addr, features_dir=str(tmp_path))
    fv = c.sample_all([1, 2, 9], [2], groups=["emb"])[0].features["emb"]
    assert fv.copied and fv.vids.tolist() == [1, 2, 9] and fv.tensor[2].tolist() == [9.0, 4.5]
    assert ("features", "emb", [9]) in servicer.calls


def test_features_reports_origins(fake):
    servicer, addr = fake
    servicer.rows["emb"] = {5: np.array([5.0, 2.5], dtype="<f4"), 6: np.array([6.0, 3.0], dtype="<f4"),
                            8: np.array([8.0, 4.0], dtype="<f4")}
    servicer.origins = {5: (1, 100), 6: (2, 140), 8: (1, 100)}
    c = Client(addr)
    vids, rows, origins = c.features("emb", [5, 6, 8])
    # Each origin is a row slice of rows: the vids in it are the ones it served.
    got = {(p, ts): vids[a:b].tolist() for p, ts, a, b in origins}
    assert got == {(1, 100): [5, 8], (2, 140): [6]}
    assert rows.shape[0] == 3 and vids.shape[0] == 3
    assert c.features("emb", [99])[2] == []


def test_sample_sends_vids_at_or_above_2_63_either_way(fake):
    servicer, addr = fake
    servicer.blocks = two_hops()
    c = Client(addr)
    big = (1 << 63) + 5
    list(c.sample([big, big - (1 << 64), -1], [1]))
    _, req = servicer.calls[0]
    assert list(req.seeds) == [big, big, (1 << 64) - 1]
    c.close()

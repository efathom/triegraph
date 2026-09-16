from triegraph.rpc import sampling_pb2, sampling_pb2_grpc


def test_stubs_import_and_round_trip():
    req = sampling_pb2.SampleRequest(seeds=[1, 2], fanout=[25, 10], policy=sampling_pb2.PPR_BIASED,
                                     feature_groups=["emb"], seed=7)
    back = sampling_pb2.SampleRequest.FromString(req.SerializeToString())
    assert list(back.seeds) == [1, 2] and back.policy == sampling_pb2.PPR_BIASED
    assert sampling_pb2.FP16 == 1
    ref = sampling_pb2.FeatureRef(partition_id=1, group="emb", generation=3, offset=32, length=16,
                                  dtype=sampling_pb2.FP32, rows=2, dims=2, vids=b"\0" * 16)
    assert ref.rows == 2
    resp = sampling_pb2.RefreshResponse(snapshot_ts=5, rebuilt=False, reason="too soon")
    assert not resp.rebuilt
    assert hasattr(sampling_pb2_grpc, "SamplingStub") and hasattr(sampling_pb2_grpc, "add_SamplingServicer_to_server")

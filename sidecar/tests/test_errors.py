import grpc
import pytest

from triegraph.errors import (FeaturesUnavailable, InvalidRequest, QuotaExceeded, SamplingError, SnapshotStale,
                              StaleDirectory, Unavailable, status_to_error)


class _Err(grpc.RpcError):
    def __init__(self, code, details):
        self._code, self._details = code, details

    def code(self):
        return self._code

    def details(self):
        return self._details


@pytest.mark.parametrize("code,msg,cls", [
    (grpc.StatusCode.FAILED_PRECONDITION, "sampling: partition 3's snapshot is at 5, older than the 9 asked", SnapshotStale),
    (grpc.StatusCode.RESOURCE_EXHAUSTED, "quota", QuotaExceeded),
    (grpc.StatusCode.UNAVAILABLE, "sampling: partitions [1] refused vertices the directory routes to them; the directory is behind a split", StaleDirectory),
    (grpc.StatusCode.UNAVAILABLE, "dial tcp: refused", Unavailable),
    (grpc.StatusCode.INVALID_ARGUMENT, "seeds and fanout are required", InvalidRequest),
    (grpc.StatusCode.INTERNAL, "boom", SamplingError),
])
def test_status_mapping(code, msg, cls):
    err = status_to_error(_Err(code, msg))
    assert isinstance(err, cls) and msg in str(err)


def test_snapshot_stale_names_partitions():
    err = status_to_error(_Err(grpc.StatusCode.FAILED_PRECONDITION,
                               "sampling: partition 3's snapshot is at 5, older than the 9 asked; call RefreshSnapshot"))
    assert isinstance(err, SnapshotStale) and err.partitions == [3]
    assert (err.snapshot_ts, err.asked_ts) == (5, 9)
    bare = status_to_error(_Err(grpc.StatusCode.FAILED_PRECONDITION, "sampling: partition 3 is not ready"))
    assert bare.partitions == [3] and (bare.snapshot_ts, bare.asked_ts) == (None, None)


def test_feature_statuses():
    err = status_to_error(_Err(grpc.StatusCode.UNIMPLEMENTED, "sampling: features for a partition this node does not hold: vertex 9 is in partition 2"),
                          features=True, group="emb")
    assert isinstance(err, FeaturesUnavailable) and err.group == "emb" and err.partition == 2
    assert isinstance(status_to_error(_Err(grpc.StatusCode.NOT_FOUND, "no such feature group"), features=True, group="x"),
                      FeaturesUnavailable)

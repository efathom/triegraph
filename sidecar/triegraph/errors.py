"""Errors the sidecar raises. One class per server outcome; nothing is
swallowed, and an empty batch is only ever the result of degree-0 seeds."""
import re

import grpc


class SamplingError(Exception):
    """Base of every error the sidecar raises."""


class SnapshotStale(SamplingError):
    """A partition's snapshot is older than the timestamp asked, and a
    refresh did not cure it (FAILED_PRECONDITION). snapshot_ts and
    asked_ts are the two timestamps the server named, None if it did
    not."""

    def __init__(self, message, partitions, snapshot_ts=None, asked_ts=None):
        super().__init__(message)
        self.partitions = partitions
        self.snapshot_ts, self.asked_ts = snapshot_ts, asked_ts


class QuotaExceeded(SamplingError):
    """RESOURCE_EXHAUSTED: the node's draw quota, or a gather region full
    of spans other streams still hold. Retry later."""


class Unavailable(SamplingError):
    """UNAVAILABLE: the node cannot serve the request now."""


class StaleDirectory(Unavailable):
    """The partition directory is behind a split; the node refused rather
    than answer short. Retry once PD has caught up."""


class FeaturesUnavailable(SamplingError):
    """Feature rows the node cannot give: a partition it does not hold
    (UNIMPLEMENTED) or a group no partition has (NOT_FOUND)."""

    def __init__(self, message, group=None, partition=None):
        super().__init__(message)
        self.group, self.partition = group, partition


class InvalidRequest(SamplingError):
    """INVALID_ARGUMENT."""


class ConcurrentSample(SamplingError):
    """A sample() was started while a previous one is still open: its
    spans could be overwritten. Exhaust or close the previous one."""


class ArenaMismatch(SamplingError):
    """A feature group file is not what the ref (or its own header) says."""


_PARTITION = re.compile(r"partition (\d+)")
_STALE_TS = re.compile(r"snapshot is at (\d+), older than the (\d+) asked")


def status_to_error(err, *, features=False, group=None):
    """The typed error for a gRPC status."""
    code, msg = err.code(), err.details() or ""
    if code == grpc.StatusCode.FAILED_PRECONDITION:
        m = _STALE_TS.search(msg)
        return SnapshotStale(msg, [int(p) for p in _PARTITION.findall(msg)],
                             snapshot_ts=int(m.group(1)) if m else None, asked_ts=int(m.group(2)) if m else None)
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        return QuotaExceeded(msg)
    if code == grpc.StatusCode.UNAVAILABLE:
        return StaleDirectory(msg) if "split" in msg else Unavailable(msg)
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return InvalidRequest(msg)
    if features and code in (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.NOT_FOUND):
        m = _PARTITION.search(msg)
        return FeaturesUnavailable(msg, group=group, partition=int(m.group(1)) if m else None)
    return SamplingError(f"{code.name}: {msg}")

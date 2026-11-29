"""Triegraph's same-host trainer attachment (design 2026-09-14, M4-4)."""

from .blocks import decode_edges, decode_vids
from .client import Client, FeatureView, Hop, Refresh
from .deltas import Delta, Edges, FeatureRows, ResumePoint
from .errors import (ArenaMismatch, ConcurrentSample, FeaturesUnavailable, InvalidRequest, QuotaExceeded,
                     SamplingError, SnapshotStale, StaleDirectory, Unavailable)

__all__ = ["Client", "FeatureView", "Hop", "Refresh", "Delta", "Edges", "FeatureRows", "ResumePoint", "decode_edges", "decode_vids", "ArenaMismatch",
           "ConcurrentSample", "FeaturesUnavailable", "InvalidRequest", "QuotaExceeded", "SamplingError",
           "SnapshotStale", "StaleDirectory", "Unavailable"]

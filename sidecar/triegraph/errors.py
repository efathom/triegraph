"""Errors the sidecar raises. One class per server outcome; nothing is
swallowed, and an empty batch is only ever the result of degree-0 seeds."""


class SamplingError(Exception):
    """Base of every error the sidecar raises."""


class ArenaMismatch(SamplingError):
    """A feature group file is not what the ref (or its own header) says."""

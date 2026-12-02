"""Readers for Triegraph's packed columns (design 2026-09-12, §3).

Every column is a numpy view over the incoming bytes: nothing is parsed
or copied. A block that lies about its size raises rather than truncates.
"""
import struct
import warnings

import numpy as np
import torch

EDGE_MAGIC = b"TGEB"
EDGE_HEADER = 32
FLAG_WEIGHTS = 1

# Column order and dtype behind the header, weights last and optional.
_EDGE_COLUMNS = (("seed", "<u8"), ("src", "<u8"), ("dst", "<u8"), ("etype", "<u2"), ("hop", "u1"))


def decode_edges(buf):
    """Return the edge block's columns as a dict of numpy views."""
    if len(buf) < EDGE_HEADER or buf[:4] != EDGE_MAGIC:
        raise ValueError("not an edge block")
    version, n = struct.unpack_from("<II", buf, 4)
    flags = struct.unpack_from("<Q", buf, 16)[0]
    if version != 1:
        raise ValueError(f"edge block version {version}, want 1")
    with_weights = bool(flags & FLAG_WEIGHTS)
    size = EDGE_HEADER + n * (8 + 8 + 8 + 2 + 1) + (n * 4 if with_weights else 0)
    if len(buf) != size:
        raise ValueError(f"edge block is {len(buf)} bytes, header implies {size}")
    off = EDGE_HEADER
    cols = {}
    for name, dt in _EDGE_COLUMNS:
        arr = np.frombuffer(buf, dtype=dt, count=n, offset=off)
        cols[name] = arr
        off += n * arr.itemsize
    if with_weights:
        cols["weight"] = np.frombuffer(buf, dtype="<f4", count=n, offset=off)
    return cols


def decode_vids(buf):
    """Return a bare fixed64[] column as a numpy view."""
    if len(buf) % 8:
        raise ValueError(f"vid column is {len(buf)} bytes, not a multiple of 8")
    return np.frombuffer(buf, dtype="<u8")


def as_tensor(arr):
    """torch.from_numpy without the read-only warning: the arrays here
    view bytes objects and read-only mappings on purpose, and torch's
    warning is about writes we never make."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        return torch.from_numpy(arr)


def vid_i64(v):
    """A vid as the int64 view the sidecar's tensors hold: the server's ids
    are uint64, so ids at or above 2**63 come back negative. Accepts either
    form."""
    v = int(v)
    return v - (1 << 64) if v >= 1 << 63 else v

import os
import struct

import numpy as np
import pytest

from triegraph.blocks import decode_edges, decode_vids


def _block(n, with_weights):
    flags = 1 if with_weights else 0
    hdr = b"TGEB" + struct.pack("<III", 1, n, 0) + struct.pack("<Q", flags) + b"\0" * 8
    seed = np.arange(n, dtype="<u8") * 10
    src = np.arange(n, dtype="<u8")
    dst = np.arange(n, dtype="<u8") + 100
    etype = np.full(n, 3, dtype="<u2")
    hop = np.zeros(n, dtype="u1")
    body = seed.tobytes() + src.tobytes() + dst.tobytes() + etype.tobytes() + hop.tobytes()
    if with_weights:
        body += np.full(n, 0.5, dtype="<f4").tobytes()
    return hdr + body


@pytest.mark.parametrize("with_weights", [False, True])
def test_round_trip(with_weights):
    cols = decode_edges(_block(4, with_weights))
    assert list(cols["seed"]) == [0, 10, 20, 30]
    assert list(cols["dst"]) == [100, 101, 102, 103]
    assert ("weight" in cols) == with_weights
    if with_weights:
        assert list(cols["weight"]) == [0.5] * 4


def test_size_is_checked():
    with pytest.raises(ValueError):
        decode_edges(_block(4, False)[:-1])


def test_vids():
    assert list(decode_vids(np.array([5, 0], dtype="<u8").tobytes())) == [5, 0]
    with pytest.raises(ValueError):
        decode_vids(b"\0\0\0")


def test_block_from_go():
    # Written by the Go test in internal/sampling; absent when run alone.
    path = os.environ.get("TRIEGRAPH_EDGE_BLOCK")
    if not path:
        pytest.skip("no Go-written block")
    with open(path, "rb") as f:
        cols = decode_edges(f.read())
    assert list(cols["src"]) == [1, 2, 7]
    assert list(cols["etype"]) == [3, 3, 65535]
    assert list(cols["hop"]) == [0, 1, 0]

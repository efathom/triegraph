import os

import numpy as np
import pytest

from triegraph.arenas import GROUP_HEADER, GroupFile, group_path, write_group
from triegraph.errors import ArenaMismatch


def rows_for(vids):
    return np.array([[v, v / 2] for v in vids], dtype="<f4")


def test_write_then_map_span_and_row(tmp_path):
    vids = np.array([10, 20, 30], dtype="<u8")
    path = group_path(str(tmp_path), 1, "emb", 3)
    write_group(path, 1, "emb", 3, vids, rows_for(vids))
    assert os.path.basename(path) == "1-emb-3.arena"
    g = GroupFile(path)
    assert (g.partition, g.group, g.generation, g.rows, g.dims, g.dtype) == (1, "emb", 3, 3, 2, np.dtype("<f4"))
    # Row 1 (vid 20) sits right after row 0 in the sealed region.
    span = g.span(GROUP_HEADER + 8, 16)
    assert span.shape == (2, 2)
    assert span[0].tolist() == [20.0, 10.0] and span[1].tolist() == [30.0, 15.0]
    assert span.base is not None  # a view, not a copy
    assert g.row(30).tolist() == [30.0, 15.0] and g.row(99) is None
    lo, hi = g.address_range
    assert lo <= span.ctypes.data < hi
    g.close()


def test_header_mismatch_is_loud(tmp_path):
    path = str(tmp_path / "junk.arena")
    with open(path, "wb") as f:
        f.write(b"NOPE" + b"\0" * 60)
    with pytest.raises(ArenaMismatch):
        GroupFile(path)
    vids = np.array([1], dtype="<u8")
    good = group_path(str(tmp_path), 2, "emb", 7)
    write_group(good, 2, "emb", 7, vids, rows_for(vids))
    g = GroupFile(good)
    with pytest.raises(ArenaMismatch):
        g.span(0, 10 ** 9)  # past the mapping
    with pytest.raises(ArenaMismatch):
        g.span(GROUP_HEADER, 3)  # not a whole number of rows


def test_fp16_group(tmp_path):
    vids = np.array([5], dtype="<u8")
    path = group_path(str(tmp_path), 1, "half", 1)
    write_group(path, 1, "half", 1, vids, np.array([[1.0, -2.0, 0.5]], dtype="<f2"))
    g = GroupFile(path)
    assert g.dtype == np.dtype("<f2") and g.dims == 3
    assert g.row(5).tolist() == [1.0, -2.0, 0.5]

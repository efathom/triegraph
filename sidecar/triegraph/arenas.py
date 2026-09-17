"""Feature group files: the node's sealed, per-generation feature arenas,
mapped read-only so a ref's (offset, length) is a tensor view over
database memory (design 2026-09-12 §5; 2026-09-14 §4).

File layout, written by internal/features/group.go:

    [magic "TGFA" 4][version u32][rows u32][dims u32][dtype u8][pad 3][generation u64][pad 4]  = 32 bytes
    rows x dims x width bytes            the rows, in vid order
    rows x 8 bytes                       the vid index, ascending
    max(4 x rows x dims x width, 4 MiB)  gather scratch (server spans land here)

The scratch size is the server's choice (group.go scratchLen); the
reader accepts any tail past the index, and write_group here pads one
row-region's worth.

Note: generation sits at bytes [20:28]; the header is exactly 32 bytes, so
only 4 pad bytes follow it (28..32), not 8 -- confirmed against
internal/features/group.go's groupHeaderLen = 32.
"""
import mmap
import os
import struct

import numpy as np

from .errors import ArenaMismatch

GROUP_MAGIC = b"TGFA"
GROUP_VERSION = 1
GROUP_HEADER = 32
_DTYPES = {0: np.dtype("<f4"), 1: np.dtype("<f2")}
_DTYPE_CODES = {np.dtype("<f4"): 0, np.dtype("<f2"): 1}


def group_path(features_dir, partition, group, generation):
    """<features_dir>/<pid>-<group>-<gen>.arena, as the server names it."""
    return os.path.join(features_dir, f"{partition}-{group}-{generation}.arena")


def write_group(path, partition, group, generation, vids, rows):
    """Write a group file in the server's layout. For tests and tools: the
    server writes its own; this exists so the reader can be tested against
    the documented layout without a running node."""
    vids = np.ascontiguousarray(vids, dtype="<u8")
    rows = np.ascontiguousarray(rows)
    if rows.ndim != 2 or rows.shape[0] != len(vids):
        raise ValueError("rows must be (len(vids), dims)")
    if rows.dtype not in _DTYPE_CODES:
        raise ValueError(f"unsupported dtype {rows.dtype}; float32 or float16")
    order = np.argsort(vids, kind="stable")
    vids, rows = vids[order], rows[order]
    n, dims = rows.shape
    hdr = GROUP_MAGIC + struct.pack("<III", GROUP_VERSION, n, dims) + bytes([_DTYPE_CODES[rows.dtype]]) + b"\0" * 3
    hdr += struct.pack("<Q", generation) + b"\0" * 4
    assert len(hdr) == GROUP_HEADER
    body = rows.tobytes()
    with open(path, "wb") as f:
        f.write(hdr)
        f.write(body)
        f.write(vids.tobytes())
        # Scratch region for gathered spans; the server sizes its own at
        # max(4 x rows, 4 MiB), the reader accepts any tail.
        f.write(b"\0" * len(body))
    _ = partition, group  # named by the path; not in the header


class GroupFile:
    """One mapped (partition, group, generation) file."""

    def __init__(self, path):
        self.path = path
        base = os.path.basename(path)
        try:
            pid, rest = base.split("-", 1)
            group, gen = rest.rsplit("-", 1)
            self.partition, self.group, self.generation = int(pid), group, int(gen.removesuffix(".arena"))
        except ValueError as e:
            raise ArenaMismatch(f"{path}: not a <pid>-<group>-<gen>.arena name") from e
        self._f = open(path, "rb")
        size = os.fstat(self._f.fileno()).st_size
        if size < GROUP_HEADER:
            self._f.close()
            raise ArenaMismatch(f"{path}: {size} bytes, shorter than the header")
        self._mm = mmap.mmap(self._f.fileno(), size, access=mmap.ACCESS_READ)
        self._buf = np.frombuffer(self._mm, dtype=np.uint8)  # the whole mapping, for slicing
        hdr = bytes(self._buf[:GROUP_HEADER])
        if hdr[:4] != GROUP_MAGIC:
            self.close()
            raise ArenaMismatch(f"{path}: magic {hdr[:4]!r}, want {GROUP_MAGIC!r}")
        version, rows, dims = struct.unpack_from("<III", hdr, 4)
        dtype_code = hdr[16]
        generation = struct.unpack_from("<Q", hdr, 20)[0]
        if version != GROUP_VERSION or dtype_code not in _DTYPES or dims == 0:
            self.close()
            raise ArenaMismatch(f"{path}: version {version}, dtype {dtype_code}, dims {dims}")
        if generation != self.generation:
            self.close()
            raise ArenaMismatch(f"{path}: header generation {generation} differs from the file name's")
        self.rows, self.dims, self.dtype = rows, dims, _DTYPES[dtype_code]
        self.width = dims * self.dtype.itemsize
        data_end = GROUP_HEADER + rows * self.width
        if size < data_end + rows * 8:
            self.close()
            raise ArenaMismatch(f"{path}: {size} bytes, header implies at least {data_end + rows * 8}")
        self._index_vids = np.frombuffer(self._mm, dtype="<u8", count=rows, offset=data_end)
        self._size = size

    @property
    def address_range(self):
        base = self._buf.ctypes.data
        return base, base + self._size

    def contains(self, ptr):
        lo, hi = self.address_range
        return lo <= ptr < hi

    def span(self, offset, length):
        """A (length // width, dims) view at offset: what a FeatureRef names."""
        if offset < GROUP_HEADER or offset + length > self._size:
            raise ArenaMismatch(f"{self.path}: span [{offset}, {offset + length}) is outside the {self._size}-byte file")
        if length % self.width:
            raise ArenaMismatch(f"{self.path}: span of {length} bytes is not whole {self.width}-byte rows")
        n = length // self.width
        return np.frombuffer(self._mm, dtype=self.dtype, count=n * self.dims, offset=offset).reshape(n, self.dims)

    def row(self, vid):
        """The sealed row of vid, or None: a lookup through the file's index."""
        i = int(np.searchsorted(self._index_vids, vid))
        if i >= self.rows or self._index_vids[i] != vid:
            return None
        return self.span(GROUP_HEADER + i * self.width, self.width)[0]

    def close(self):
        # The numpy views hold the mmap alive; closing the file object and
        # dropping our references lets the mapping go when the last view does.
        self._f.close()

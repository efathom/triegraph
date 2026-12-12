package kv

import "encoding/binary"

// OwnerVID reports the vertex a row belongs to.
//
// This is the function a split is built on: a partition is cut by vertex-id
// range, and every row moves with its owning vertex. Getting it wrong does
// not fail loudly — it leaves half a vertex's edges in the old partition,
// and the query engine then returns fewer rows than exist.
//
// The owning vertex is NOT at a fixed place. For the five adjacency and
// vertex tags it sits immediately after the header; for the two index tags
// it is the last eight bytes, after a variable-length value. Per-partition
// singletons (stats, apply state, the id counter) have no owner at all and
// must never be moved.
func OwnerVID(key []byte) (uint64, bool) {
	if len(key) <= HdrLen {
		return 0, false
	}
	switch Tag(key[PIDLen]) {
	case TagAdjOut, TagAdjIn, TagVertexProp, TagVertexStub, TagReplicaDir:
		if len(key) < HdrLen+8 {
			return 0, false
		}
		return binary.BigEndian.Uint64(key[HdrLen:]), true
	case TagLabelIndex, TagPropIndex:
		// vid is the suffix, after labelID (and for 0x06 a propID and an
		// encoded value of unbounded length).
		if len(key) < HdrLen+8 {
			return 0, false
		}
		return binary.BigEndian.Uint64(key[len(key)-8:]), true
	case TagTxnData, TagTxnLock, TagTxnWrite:
		// A transactional row is owned by whatever its USER key is owned
		// by. The user key is a complete kv key, so this is one level of
		// unwrapping, not a general recursion. Without it a split moves a
		// vertex's data but leaves its locks behind, and the vertex is then
		// permanently in doubt in a partition that no longer holds it.
		inner := key[HdrLen:]
		if Tag(key[PIDLen]) != TagTxnLock {
			if len(inner) < 8 {
				return 0, false
			}
			inner = inner[:len(inner)-8] // strip the version suffix
		}
		return OwnerVID(inner)
	default:
		// TagStats, TagApplyState and anything unrecognised are
		// per-partition, not per-vertex. TagExtID IS per-vertex, but its
		// vertex is in the value, not the key: a split or merge finds it
		// with extIDVersions, never here.
		return 0, false
	}
}

// RangeScannable reports whether a tag's rows can be selected by a vid range
// with a prefix seek.
//
// The index tags cannot: their vid is the last eight bytes of a
// variable-length key, so selecting a vid range means reading the whole tag
// and classifying row by row. A split does exactly that, and it is the
// reason a split is a bounded scan rather than a couple of range deletes.
func RangeScannable(t Tag) bool {
	switch t {
	case TagAdjOut, TagAdjIn, TagVertexProp, TagVertexStub, TagReplicaDir:
		return true
	}
	return false
}

// PartitionTagPrefix covers one tag within one partition.
func PartitionTagPrefix(pid uint32, t Tag) []byte {
	k := make([]byte, HdrLen)
	putHdr(k, pid, t)
	return k
}

// RewritePID returns a copy of key under a different partition.
//
// A copy, not an in-place edit: a split rewrites keys inside an iterator
// whose buffers Badger reuses between steps, and mutating one would corrupt
// the scan that produced it.
func RewritePID(key []byte, pid uint32) []byte {
	out := make([]byte, len(key))
	copy(out, key)
	binary.BigEndian.PutUint32(out[0:PIDLen], pid)
	return out
}

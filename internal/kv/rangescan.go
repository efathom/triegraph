package kv

import (
	"encoding/binary"
	"fmt"

	badger "github.com/dgraph-io/badger/v4"
)

// VIDRange is a half-open vertex-id range [Lo, Hi).
type VIDRange struct {
	Lo, Hi uint64
}

// FullRange covers every vertex id.
func FullRange() VIDRange { return VIDRange{Lo: 0, Hi: ^uint64(0)} }

func (r VIDRange) Contains(vid uint64) bool { return vid >= r.Lo && vid < r.Hi }
func (r VIDRange) Empty() bool              { return r.Hi <= r.Lo }

// Adjacent reports whether r abuts o with no gap, in either order. Merge is
// only legal between adjacent ranges: merging across a gap would claim
// coverage of vertex ids neither partition holds.
func (r VIDRange) Adjacent(o VIDRange) bool { return r.Hi == o.Lo || o.Hi == r.Lo }

// PartitionOf reports the partition a key belongs to.
func PartitionOf(key []byte) uint32 {
	if len(key) < PIDLen {
		return 0
	}
	return binary.BigEndian.Uint32(key[:PIDLen])
}

// vidTags are the tags whose rows belong to a vertex, in the order a split
// walks them.
var vidTags = []Tag{
	TagAdjOut, TagAdjIn, TagVertexProp, TagVertexStub, TagReplicaDir,
	TagLabelIndex, TagPropIndex,
	// Transactional rows move with the vertex their user key belongs to.
	// Leaving a lock behind would leave that vertex permanently in doubt in
	// a partition that no longer holds it.
	TagTxnData, TagTxnLock, TagTxnWrite,
}

// ExtractRange returns every row in [lo, hi) as ops keyed under newPID.
//
// Five of the seven vertex tags are a prefix seek. The two index tags are
// NOT: their vid is the last eight bytes of a variable-length key, so they
// are read whole and classified row by row. That is the expensive half of a
// split, and it is bounded by the size of the two indexes rather than by the
// size of the range being moved.
//
// On a managed store every VERSION of every row comes out, tombstones
// included, each carrying its version -- so the rows keep their history
// where they land. A row moved at latest only would let the new partition
// answer a read at an old timestamp differently from where the row came
// from.
func (s *Store) ExtractRange(pid uint32, lo, hi uint64, newPID uint32) ([]Op, error) {
	if newPID == 0 {
		return nil, fmt.Errorf("kv: partition 0 is reserved")
	}
	var ops []Op
	err := s.db.View(func(txn *badger.Txn) error {
		for _, tg := range vidTags {
			prefix := PartitionTagPrefix(pid, tg)
			opts := badger.DefaultIteratorOptions
			opts.Prefix = prefix
			opts.AllVersions = s.managed
			it := txn.NewIterator(opts)

			// Range-scannable tags start at the range's low bound; the
			// index tags must start at the beginning of the tag.
			seek := prefix
			if RangeScannable(tg) {
				seek = append(append([]byte(nil), prefix...), make([]byte, 8)...)
				binary.BigEndian.PutUint64(seek[HdrLen:], lo)
			}
			for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
				item := it.Item()
				vid, ok := OwnerVID(item.Key())
				if !ok || vid < lo {
					continue
				}
				if vid >= hi {
					if RangeScannable(tg) {
						break // ordered by vid; nothing further qualifies
					}
					continue
				}
				op := Op{Key: RewritePID(item.KeyCopy(nil), newPID)}
				if s.managed {
					op.Version = item.Version()
				}
				if item.IsDeletedOrExpired() {
					op.Delete = true
				} else {
					val, err := item.ValueCopy(nil)
					if err != nil {
						it.Close()
						return err
					}
					op.Val = val
				}
				ops = append(ops, op)
			}
			it.Close()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ops, nil
}

// DeleteRange removes every row in [lo, hi) from a partition.
//
// On an unmanaged store the rows are physically deleted. On a managed
// store, when ts is non-zero, they are TOMBSTONED at ts: a reader at an
// older timestamp -- one routed by a directory from before the split --
// still finds them, and a reader at or after ts does not. That is the
// version of "gone" a snapshot read can live with. One tombstone per key,
// not per version; the old versions stay until GC reclaims them.
func (s *Store) DeleteRange(pid uint32, lo, hi uint64, ts uint64) error {
	var keys [][]byte
	err := s.db.View(func(txn *badger.Txn) error {
		for _, tg := range vidTags {
			prefix := PartitionTagPrefix(pid, tg)
			opts := badger.DefaultIteratorOptions
			opts.Prefix = prefix
			opts.PrefetchValues = false
			it := txn.NewIterator(opts)
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				vid, ok := OwnerVID(it.Item().Key())
				if !ok || vid < lo || vid >= hi {
					continue
				}
				keys = append(keys, it.Item().KeyCopy(nil))
			}
			it.Close()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	if s.managed {
		if ts == 0 {
			return fmt.Errorf("kv: managed DeleteRange needs a timestamp for its tombstones")
		}
		ops := make([]Op, 0, len(keys))
		for _, k := range keys {
			ops = append(ops, Op{Key: k, Delete: true})
		}
		return s.ApplyOpsAt(ts, ops)
	}
	wb := s.db.NewWriteBatch()
	defer wb.Cancel()
	for _, k := range keys {
		if err := wb.Delete(k); err != nil {
			return err
		}
	}
	return s.write(wb.Flush)
}

// PartitionSize estimates a partition's on-disk bytes.
//
// Two things it is not, both of which are fine for its one caller — a
// scheduler asking "is this over 16 GiB?":
//
//   - It sums SST TABLES, so a partition still sitting in the memtable
//     estimates to zero. A partition that has never been flushed is orders
//     of magnitude below any split threshold, so zero is the right answer.
//   - It does not count the value log. Values above Options.ValueThreshold
//     live there, not in the LSM tree. For this keyspace most values are
//     nil (adjacency rows) or a few bytes (properties), so the LSM size
//     tracks the data closely — but a graph loaded with large blobs would
//     read as smaller than it is.
func (s *Store) PartitionSize(pid uint32) (uint64, error) {
	// EstimateSize sums table metadata and cannot fail — it returns
	// (onDisk, uncompressed), not (size, error) — so there is no error to
	// discard here. The blank keeps the uncompressed figure: the split
	// threshold tracks bytes on disk, and mixing the two would move the
	// threshold without saying so. The error return stays for the caller's
	// sake (a future estimator can fail) and is always nil today.
	onDisk, _ := s.db.EstimateSize(PartitionPrefix(pid))
	return onDisk, nil
}

// ScanVersions walks every version of every key under prefix on a managed
// store, newest version first per key, including tombstones.
//
// This is the read half of moving or copying rows between partitions or
// replicas without losing their history. On an unmanaged store there is
// one version per key and no tombstones, and it degrades to a plain
// prefix scan with Version left zero.
//
// The whole point is the tombstones. A key deleted at version 30 and
// written at 10 must arrive at its destination as both, or a read there
// at 40 finds the value a read at the source would not.
func (s *Store) ScanVersions(prefix []byte, fn func(op Op) error) error {
	return s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.AllVersions = s.managed
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			op := Op{Key: item.KeyCopy(nil)}
			if s.managed {
				op.Version = item.Version()
			}
			if item.IsDeletedOrExpired() {
				op.Delete = true
			} else {
				v, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				op.Val = v
			}
			if err := fn(op); err != nil {
				return err
			}
		}
		return nil
	})
}

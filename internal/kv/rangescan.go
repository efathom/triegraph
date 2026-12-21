package kv

import (
	"bytes"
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
// size of the range being moved. The external-id dictionary is read whole
// too, and each entry classified by the vertex its value names (see
// extIDVersions).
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
		var err error
		ops, err = s.rangeVersions(txn, pid, lo, hi, newPID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return ops, nil
}

// rangeVersions is ExtractRange's walk inside a read transaction: every
// row of pid in [lo, hi) as an op keyed under newPID, every version of
// each on a managed store, newest first per key.
func (s *Store) rangeVersions(txn *badger.Txn, pid uint32, lo, hi uint64, newPID uint32) ([]Op, error) {
	var ops []Op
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
					return nil, err
				}
				op.Val = val
			}
			ops = append(ops, op)
		}
		it.Close()
	}
	ext, err := s.extIDVersions(txn, pid, lo, hi, newPID)
	if err != nil {
		return nil, err
	}
	return append(ops, ext...), nil
}

// extIDOwner reads the vertex an external-id row names: its value.
func extIDOwner(val []byte) (uint64, bool) {
	if len(val) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(val), true
}

// extIDVersions is rangeVersions for the external-id dictionary (tag 0x0A).
//
// Its rows belong to a vertex as surely as a label-index row does -- each
// entry lives in its vertex's partition, and the writers keep it there --
// but the vertex is in the VALUE, not the key, so OwnerVID cannot see it
// and vidTags cannot list it. Left out of the walk, a split left every
// moved vertex's entry behind in the parent, and a merge left the donor's
// entries in the donor, to be dropped with it when it retired: every
// account created in a partition that later merged away stopped resolving
// by id.
//
// A key is owned by the vertex its newest VALUE names; a tombstone above
// it does not change whose history it is. Every version of an owned key
// moves, as for the other tags. A key with no value version left names no
// one and stays.
func (s *Store) extIDVersions(txn *badger.Txn, pid uint32, lo, hi uint64, newPID uint32) ([]Op, error) {
	prefix := PartitionTagPrefix(pid, TagExtID)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.AllVersions = s.managed
	it := txn.NewIterator(opts)
	defer it.Close()
	var (
		ops   []Op
		key   []byte
		group []Op
		owner uint64
		owned bool
	)
	flush := func() {
		if owned && owner >= lo && owner < hi {
			ops = append(ops, group...)
		}
		group, owned = nil, false
	}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		if key == nil || !bytes.Equal(item.Key(), key) {
			flush()
			key = item.KeyCopy(nil)
		}
		op := Op{Key: RewritePID(key, newPID)}
		if s.managed {
			op.Version = item.Version()
		}
		if item.IsDeletedOrExpired() {
			op.Delete = true
		} else {
			val, err := item.ValueCopy(nil)
			if err != nil {
				return nil, err
			}
			op.Val = val
			if !owned {
				owner, owned = extIDOwner(val) // newest first: the first value decides
			}
		}
		group = append(group, op)
	}
	flush()
	return ops, nil
}

// MergeRange returns the ops that give partition into the donor from's
// rows in [lo, hi), as a merge needs them: ExtractRange's copy, plus a
// repair of what into still holds of that range from when it last owned
// it.
//
// That leftover is the split's doing. A split tombstones the moved rows in
// the parent at its own timestamp (DeleteRange), so a reader routed by an
// older directory still finds them below it. When the parent later
// absorbs the range back, those tombstones are still there, NEWER than
// every version the donor carried away at the split. Copied in alone, the
// donor's versions land underneath them, and every row nobody wrote since
// the split -- a vertex's stub, its label-index rows, its ext-id -- reads
// as deleted. Rows written since are newer than the tombstone and show,
// which is how the Cypher bank lost exactly the accounts of a range that
// split away and merged back while their balances still replayed.
//
// So each of into's tombstones in the range that the donor does not hold
// itself is overwritten, at its own version, with the donor's state at
// that version: the donor's newest version at or below it, or a tombstone
// if it has none or that is one. into then reads the donor's history of
// the range at every timestamp. Its value versions are left alone: the
// donor took every one of them at the split, so one it lacks is one its
// GC reclaimed below a newer version that shadows it.
//
// A deterministic function of the store's bytes, like ExtractRange, so
// every replica computes the same ops; and idempotent -- a repaired
// version is a value, or a tombstone already matching the donor.
func (s *Store) MergeRange(from uint32, lo, hi uint64, into uint32) ([]Op, error) {
	if into == 0 {
		return nil, fmt.Errorf("kv: partition 0 is reserved")
	}
	var ops []Op
	err := s.db.View(func(txn *badger.Txn) error {
		donor, err := s.rangeVersions(txn, from, lo, hi, into)
		if err != nil {
			return err
		}
		ops = donor
		if !s.managed {
			return nil // one version per key: the copy overwrites
		}
		own, err := s.rangeVersions(txn, into, lo, hi, into)
		if err != nil {
			return err
		}
		// The donor's versions of each key, newest first, as walked.
		byKey := map[string][]Op{}
		for _, op := range donor {
			byKey[string(op.Key)] = append(byKey[string(op.Key)], op)
		}
		for _, mine := range own {
			if !mine.Delete {
				continue
			}
			versions := byKey[string(mine.Key)]
			at := Op{Key: mine.Key, Version: mine.Version, Delete: true}
			held := false
			for _, d := range versions {
				if d.Version == mine.Version {
					held = true // the donor's own version lands there
					break
				}
				if d.Version < mine.Version {
					at.Delete, at.Val = d.Delete, d.Val
					break
				}
			}
			if held || at.Delete {
				continue // already the donor's state at that version
			}
			ops = append(ops, at)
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
		// The external-id entries of the range's vertices: owned by the
		// vertex their (latest) value names. See extIDVersions.
		prefix := PartitionTagPrefix(pid, TagExtID)
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			val, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			if vid, ok := extIDOwner(val); ok && vid >= lo && vid < hi {
				keys = append(keys, it.Item().KeyCopy(nil))
			}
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
		return scanVersions(txn, s.managed, prefix, fn)
	})
}

// VersionScan is Store.ScanVersions through an iterator opened when the
// scan is opened and walked later, perhaps from another goroutine. A
// partition copy needs exactly that: its read is fixed on the group's apply
// loop, at the index the copy is labelled with, and written off it.
//
// The iterator is opened up front, not at the walk, because opening it is
// what pins the store's tables: compaction may rewrite them afterwards, but
// what the iterator reads stays as it was when it was opened. A read
// transaction alone pins nothing on a managed store, so a discard
// timestamp moved past the read between the open and the walk could let
// compaction drop a version the read still needs.
//
// The scan sees what its transaction sees. On a managed store that is every
// version at or below the transaction's read timestamp, including versions
// written there after the scan was opened; the caller picks a timestamp no
// later write lands at or below. On an unmanaged store it is the store as
// of the transaction's start.
type VersionScan struct {
	it      *badger.Iterator
	prefix  []byte
	managed bool
}

// OpenVersionScan opens a scan of every version under prefix in this read
// transaction. The caller must Close it before discarding the transaction.
func (x *Txn) OpenVersionScan(prefix []byte) *VersionScan {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.AllVersions = x.managed
	return &VersionScan{
		it:      x.t.NewIterator(opts),
		prefix:  append([]byte(nil), prefix...),
		managed: x.managed,
	}
}

// Each walks the scan once, as Store.ScanVersions does.
func (s *VersionScan) Each(fn func(op Op) error) error {
	return walkVersions(s.it, s.managed, s.prefix, fn)
}

// Close lets go of the iterator, and with it the tables it pinned.
func (s *VersionScan) Close() { s.it.Close() }

func scanVersions(txn *badger.Txn, managed bool, prefix []byte, fn func(op Op) error) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.AllVersions = managed
	it := txn.NewIterator(opts)
	defer it.Close()
	return walkVersions(it, managed, prefix, fn)
}

func walkVersions(it *badger.Iterator, managed bool, prefix []byte, fn func(op Op) error) error {
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		op := Op{Key: item.KeyCopy(nil)}
		if managed {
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
}

// PartitionCopySize estimates the bytes a copy of partition pid will hold:
// its LSM tables (PartitionSize) plus its share of the value log.
//
// A value above the store's ValueThreshold (1 KiB by default) lives in the
// value log, not the LSM tree, and the value log is not kept by prefix, so
// a partition's part of it cannot be summed. It is taken in proportion to
// the partition's part of the LSM tree: the store's value log times
// PartitionSize over the store's LSM size. That is an estimate, and so is
// PartitionSize, but it costs only table metadata, where summing the
// partition exactly would be a pass over every key of it before the copy
// makes its own. Badger refreshes its store sizes about once a minute, and
// reports none when its metrics are off; the estimate is then the LSM part
// alone.
func (s *Store) PartitionCopySize(pid uint32) (uint64, error) {
	part, err := s.PartitionSize(pid)
	if err != nil || part == 0 {
		return part, err
	}
	lsm, vlog := s.db.Size()
	if lsm <= 0 || vlog <= 0 {
		return part, nil
	}
	share := float64(vlog) * float64(part) / float64(lsm)
	return part + uint64(share), nil
}

// FirstAndLastKeys returns the first and the last key under prefix, as of
// this transaction's read: two seeks, keys only, not a scan. ok is false
// when no key is under prefix. Read-only views only: a write transaction's
// overlay is not consulted, so one is refused.
func (x *Txn) FirstAndLastKeys(prefix []byte) (first, last []byte, ok bool, err error) {
	if x.overlay != nil {
		return nil, nil, false, fmt.Errorf("kv: first and last keys under %x: not in a write transaction", prefix)
	}
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = prefix
	it := x.t.NewIterator(opts)
	it.Rewind()
	if !it.Valid() {
		it.Close()
		return nil, nil, false, nil
	}
	first = it.Item().KeyCopy(nil)
	it.Close()

	// Reverse, from the first key past every key under prefix: Seek lands
	// on the largest key at or below it.
	opts.Prefix = nil
	opts.Reverse = true
	it = x.t.NewIterator(opts)
	defer it.Close()
	end, bounded := prefixEnd(prefix)
	if bounded {
		it.Seek(end)
		if it.Valid() && bytes.Equal(it.Item().Key(), end) {
			it.Next()
		}
	} else {
		it.Rewind()
	}
	if !it.ValidForPrefix(prefix) {
		return first, first, true, nil // only the one key, gone between the seeks
	}
	return first, it.Item().KeyCopy(nil), true, nil
}

// prefixEnd is the smallest key above every key under prefix; false when
// there is none (prefix is all 0xFF).
func prefixEnd(prefix []byte) ([]byte, bool) {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xFF {
			end[i]++
			return end[:i+1], true
		}
	}
	return nil, false
}

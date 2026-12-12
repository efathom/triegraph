// Vertex lifecycle and label-index helpers (spec §4.2 tags 0x04/0x05).
// These underpin the MERGE write operator (M1-4) and ScanAll{ByLabel}
// (spec §8.5).

package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	badger "github.com/dgraph-io/badger/v4"
)

// NextVertexIDKey is the per-partition monotonic vertex counter, stored
// under TagStats with sub-key 1.
func NextVertexIDKey(pid uint32) []byte {
	k := make([]byte, HdrLen+2)
	PutStatsHdr(k, pid, 1)
	return k
}

// VertexExists reports whether a vertex stub (tag 0x04) exists for vid.
func (x *Txn) VertexExists(pid uint32, vid uint64) (bool, error) {
	_, err := x.Get(VertexStubKey(pid, vid))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// NextVertexID allocates a fresh vid via a read-modify-write of the
// per-partition counter. Safe only inside a single Update txn (the v1
// single-node path); production allocation rides the Raft apply path.
func (x *Txn) NextVertexID(pid uint32) (uint64, error) {
	k := NextVertexIDKey(pid)
	var next uint64
	if v, err := x.Get(k); err == nil {
		if len(v) != 8 {
			return 0, fmt.Errorf("kv: vertex counter for partition %d is %d bytes, want 8", pid, len(v))
		}
		next = binary.BigEndian.Uint64(v)
	} else if !errors.Is(err, ErrNotFound) {
		return 0, err
	}
	next++
	if err := x.Set(k, binary.BigEndian.AppendUint64(nil, next)); err != nil {
		return 0, err
	}
	return next, nil
}

// ErrRangeExhausted means a partition has allocated every vertex id its
// range contains.
var ErrRangeExhausted = errors.New("kv: partition's vertex-id range is exhausted")

// NextVertexIDIn allocates a fresh vid INSIDE r.
//
// The counter is a per-partition offset, so the id it yields is r.Lo + n,
// or counted from where a split or a merge last put it (VertexIDBaseKey).
// Counting within the range is the whole point: pd.Directory.Route names a partition by vertex-id
// range, so a vid outside its own partition's range is written to one
// partition and read from another — unreachable, with nothing reporting an
// error. NextVertexID (which counts from 1 regardless of range) is correct
// only for a single-partition store that owns the whole keyspace.
//
// Exhaustion is an error, never a wrap: wrapping past r.Hi would allocate an
// id the NEXT partition owns, and the two would disagree about who holds it.
func (x *Txn) NextVertexIDIn(pid uint32, r VIDRange) (uint64, error) {
	if r.Empty() {
		return 0, fmt.Errorf("kv: partition %d has an empty range [%d,%d)", pid, r.Lo, r.Hi)
	}
	next, n, err := x.nextVertexID(pid, r)
	if err != nil {
		return 0, err
	}
	if next < r.Lo || next >= r.Hi {
		return 0, fmt.Errorf("%w: partition %d would issue %d next, in [%d,%d)",
			ErrRangeExhausted, pid, next, r.Lo, r.Hi)
	}
	if err := x.Set(NextVertexIDKey(pid), binary.BigEndian.AppendUint64(nil, n+1)); err != nil {
		return 0, err
	}
	return next, nil
}

// VertexIDBaseKey is the record of where a partition's id counter counts
// from, under TagStats with sub-key 7: | base:8 | count:8 |, meaning that
// when the counter stood at count the next id was base. Absent, the next
// id is the range's low bound plus the counter.
//
// A split and a merge write it, because the low bound is wrong for both. A
// split's child is born holding ids its parent issued, and a merge widens
// a range over ids the donor issued; counting from the low bound issued
// every one of them again, and a CREATE landed its vertex on top of
// another. The counter itself is left alone: it is also how many vertices
// the partition has allocated, which the cost model reads.
func VertexIDBaseKey(pid uint32) []byte {
	k := make([]byte, HdrLen+2)
	PutStatsHdr(k, pid, 7)
	return k
}

// EncodeVertexIDBase is the value of VertexIDBaseKey.
func EncodeVertexIDBase(base, count uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, base), count)
}

// NextFreeVertexID is the id a partition holding r would issue next, which
// is above every id it has issued, and the counter it is derived from. It
// issues nothing, and the id may lie outside r: the range is then
// exhausted.
func (x *Txn) NextFreeVertexID(pid uint32, r VIDRange) (next, count uint64, err error) {
	return x.nextVertexID(pid, r)
}

func (x *Txn) nextVertexID(pid uint32, r VIDRange) (next, n uint64, err error) {
	switch v, err := x.Get(NextVertexIDKey(pid)); {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return 0, 0, err
	case len(v) != 8:
		return 0, 0, fmt.Errorf("kv: vertex counter for partition %d is %d bytes, want 8", pid, len(v))
	default:
		n = binary.BigEndian.Uint64(v)
	}
	base, from := r.Lo, uint64(0)
	switch v, err := x.Get(VertexIDBaseKey(pid)); {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return 0, 0, err
	case len(v) != 16:
		return 0, 0, fmt.Errorf("kv: vertex-id base for partition %d is %d bytes, want 16", pid, len(v))
	default:
		base, from = binary.BigEndian.Uint64(v[:8]), binary.BigEndian.Uint64(v[8:])
	}
	if n < from || n-from > ^uint64(0)-base {
		return 0, 0, fmt.Errorf("kv: partition %d's vertex counter %d does not count from its base (%d at %d)",
			pid, n, base, from)
	}
	return base + (n - from), n, nil
}

// CreateVertex writes the vertex stub (tag 0x04) and a label-index entry
// (tag 0x05) per label, maintaining the per-label cardinality counters.
// Idempotent for an existing vid: re-creating a vertex with a label it
// already carries does not double-count it.
func (x *Txn) CreateVertex(pid uint32, vid uint64, labels []uint16) error {
	if err := x.Set(VertexStubKey(pid, vid), nil); err != nil {
		return err
	}
	for _, l := range labels {
		key := LabelIndexKey(pid, l, vid)
		if _, err := x.Get(key); err == nil {
			continue // already carries this label
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if err := x.Set(key, nil); err != nil {
			return err
		}
		if err := x.bumpCounter(LabelCardinalityKey(pid, l)); err != nil {
			return err
		}
	}
	return nil
}

// FirstLabelVertex returns the lowest vid carrying all labels (ascending
// label-index scan, tag 0x05) — the MERGE match path (spec §8.3). Empty
// labels never match (a label-less MERGE always creates, v1).
//
// The scan is driven from the RAREST label, so the work is proportional to
// the smallest label set rather than to whichever label the caller happened
// to write first: `MERGE (n:Person:Employee)` on LDBC would otherwise scan
// every Person. Rarity comes from LabelCardinality; with no statistics
// recorded the order is the caller's, which is the previous behaviour.
// The result does not depend on the order either way — it is the lowest vid
// carrying every label.
func (x *Txn) FirstLabelVertex(pid uint32, labels []uint16) (uint64, bool, error) {
	if len(labels) == 0 {
		return 0, false, nil
	}
	drive, rest := x.rarestFirst(pid, labels)

	prefix := LabelIndexPrefix(pid, drive)
	it := x.t.NewIterator(badger.IteratorOptions{Prefix: prefix})
	defer it.Close()

	// The driving scan is ascending, so the first vid that carries every
	// label is already the lowest one — the loop returns on the first hit
	// and there is nothing to track across iterations.
	//
	// Recorded as a range read up to the hit (or the whole label when
	// there is none): a MERGE that matched nothing and created, replicated
	// as effects, must fail at apply if another node's MERGE created the
	// same thing first -- which only a check on the SCAN can see.
	rec := x.newScanRecorder()
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		k := it.Item().Key()
		rec.visit(k, nil)
		vid := binary.BigEndian.Uint64(k[HdrLen+2:])
		ok := true
		for _, l := range rest {
			if _, err := x.Get(LabelIndexKey(pid, l, vid)); errors.Is(err, ErrNotFound) {
				ok = false
				break
			} else if err != nil {
				return 0, false, err
			}
		}
		if ok {
			x.recordScan(rec, prefix, nil, false)
			return vid, true, nil
		}
	}
	x.recordScan(rec, prefix, nil, true)
	return 0, false, nil
}

// rarestFirst splits labels into the one with the smallest recorded
// cardinality and the remainder.
func (x *Txn) rarestFirst(pid uint32, labels []uint16) (drive uint16, rest []uint16) {
	best, bestN := 0, ^uint64(0)
	for i, l := range labels {
		n, err := x.LabelCardinality(pid, l)
		if err != nil || n == 0 {
			continue // unknown: leave it out of the running
		}
		if n < bestN {
			best, bestN = i, n
		}
	}
	rest = make([]uint16, 0, len(labels)-1)
	rest = append(rest, labels[:best]...)
	rest = append(rest, labels[best+1:]...)
	return labels[best], rest
}

// LabelCardinalityKey holds the number of vertices carrying a label, under
// TagStats sub-key 2|labelID. It is the seed of the M1-3 cost model and the
// input to FirstLabelVertex's rarest-first ordering.
func LabelCardinalityKey(pid uint32, label uint16) []byte {
	k := make([]byte, HdrLen+2+2)
	PutStatsHdr(k, pid, 2)
	binary.BigEndian.PutUint16(k[HdrLen+2:], label)
	return k
}

// LabelCardinality reports how many vertices carry label, or 0 if no count
// has been recorded.
func (x *Txn) LabelCardinality(pid uint32, label uint16) (uint64, error) {
	return x.counter(LabelCardinalityKey(pid, label))
}

// EdgeTypeCountKey holds the number of edges of a type, under TagStats
// sub-key 4. It seeds the planner's degree estimates.
func EdgeTypeCountKey(pid uint32, etype uint16) []byte {
	k := make([]byte, HdrLen+2+2)
	PutStatsHdr(k, pid, 4)
	binary.BigEndian.PutUint16(k[HdrLen+2:], etype)
	return k
}

// EdgeTypeCount reports how many edges of etype exist, or 0 if unrecorded.
func (x *Txn) EdgeTypeCount(pid uint32, etype uint16) (uint64, error) {
	return x.counter(EdgeTypeCountKey(pid, etype))
}

// counter reads an 8-byte statistics counter, treating absence as zero.
func (x *Txn) counter(key []byte) (uint64, error) {
	v, err := x.Get(key)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("kv: counter is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}

// bumpCounter adds one to a statistics counter.
func (x *Txn) bumpCounter(key []byte) error {
	if x.deferred != nil {
		x.deferred[string(key)]++
		return nil
	}
	n, err := x.counter(key)
	if err != nil {
		return err
	}
	return x.Set(key, binary.BigEndian.AppendUint64(nil, n+1))
}

// DeferCounters makes this transaction COLLECT its counter bumps rather
// than apply them, so the caller can add them up across many transactions
// and apply the totals once.
//
// A counter bump is a read-modify-write on one shared key. Under
// concurrent commits every transaction that bumps the same counter
// conflicts with every other, and a bulk load bumps one per edge type on
// every edge -- so with the bumps applied inline, concurrent edge batches
// conflict on every commit and serialise. Deferred, the batches touch only
// their own adjacency keys and commit in parallel; the counters are
// stale for the duration of the load, which nothing on that path reads.
func (x *Txn) DeferCounters() { x.deferred = map[string]uint64{} }

// DeferredCounters returns the bumps this transaction collected, keyed by
// the counter key's bytes. Empty if DeferCounters was not called.
func (x *Txn) DeferredCounters() map[string]uint64 { return x.deferred }

// AddCounter adds delta to a counter. It is how deferred bumps are applied.
func (x *Txn) AddCounter(key []byte, delta uint64) error {
	n, err := x.counter(key)
	if err != nil {
		return err
	}
	return x.Set(key, binary.BigEndian.AppendUint64(nil, n+delta))
}

// ForEachLabelCount calls fn for every recorded label cardinality.
func (x *Txn) ForEachLabelCount(pid uint32, fn func(label uint16, n uint64) error) error {
	return x.scanCounters(pid, 2, fn)
}

// ForEachEdgeTypeCount calls fn for every recorded edge-type count.
func (x *Txn) ForEachEdgeTypeCount(pid uint32, fn func(etype uint16, n uint64) error) error {
	return x.scanCounters(pid, 4, fn)
}

// scanCounters iterates the TagStats sub-key counters of a given sub.
func (x *Txn) scanCounters(pid uint32, sub uint16, fn func(id uint16, n uint64) error) error {
	prefix := make([]byte, HdrLen+2)
	PutStatsHdr(prefix, pid, sub)
	return x.ScanPrefix(prefix, func(k, v []byte) error {
		if len(k) != HdrLen+4 || len(v) != 8 {
			return fmt.Errorf("kv: malformed counter key/value (%d/%d bytes)", len(k), len(v))
		}
		id := binary.BigEndian.Uint16(k[HdrLen+2:])
		return fn(id, binary.BigEndian.Uint64(v))
	})
}

// ExtIDKey maps a hashed external id to an internal vid (tag 0x0A).
func ExtIDKey(pid uint32, label uint16, extID uint64) []byte {
	k := make([]byte, HdrLen+2+8)
	putHdr(k, pid, TagExtID)
	binary.BigEndian.PutUint16(k[HdrLen:], label)
	binary.BigEndian.PutUint64(k[HdrLen+2:], extID)
	return k
}

// ResolveExtID returns the vid for an external id, allocating one on first
// sight. Loaders call this for both endpoints of every edge.
func (x *Txn) ResolveExtID(pid uint32, label uint16, extID uint64) (uint64, bool, error) {
	k := ExtIDKey(pid, label, extID)
	switch v, err := x.Get(k); {
	case err == nil:
		if len(v) != 8 {
			return 0, false, fmt.Errorf("kv: ext-id entry is %d bytes, want 8", len(v))
		}
		return binary.BigEndian.Uint64(v), false, nil
	case !errors.Is(err, ErrNotFound):
		return 0, false, err
	}
	vid, err := x.NextVertexID(pid)
	if err != nil {
		return 0, false, err
	}
	if err := x.Set(k, binary.BigEndian.AppendUint64(nil, vid)); err != nil {
		return 0, false, err
	}
	return vid, true, nil
}

// LookupExtID resolves an external id to its vid without allocating one.
//
// ResolveExtID is the loader's call and mints a vid on a miss; a reader
// must not, so this reports found=false instead. The planner turns
// `WHERE v.id = k` into this lookup, which is only sound because every
// writer that stores the external-id property also records it here.
func (x *Txn) LookupExtID(pid uint32, label uint16, extID uint64) (uint64, bool, error) {
	v, err := x.Get(ExtIDKey(pid, label, extID))
	switch {
	case errors.Is(err, ErrNotFound):
		return 0, false, nil
	case err != nil:
		return 0, false, err
	case len(v) != 8:
		return 0, false, fmt.Errorf("kv: ext-id entry is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), true, nil
}

// PutExtID records the internal id assigned to a source's external id.
//
// ResolveExtID allocates a vid on a miss; this does not. A bulk loader
// assigns ids itself — it has to, because the id must land inside the
// partition's range — so it needs a plain writer.
func (x *Txn) PutExtID(pid uint32, label uint16, extID, vid uint64) error {
	return x.Set(ExtIDKey(pid, label, extID), binary.BigEndian.AppendUint64(nil, vid))
}

// LabelVertices scans the label index (tag 0x05) ascending, returning all
// vids holding label — the ScanAll{ByLabel} primitive (spec §8.5).
//
// This materializes the whole label set: at LDBC SF10 that is tens of
// millions of ids for :Comment. Measured on 200,000 vertices under one
// label, binding the FIRST row cost 13.4 ms and 8 MiB here against 55 µs
// and 1 KiB through LabelCursor.
//
// Single-partition query scans no longer come here — plan.Compile builds an
// exec.LabelScan over LabelCursor instead. What still does:
//
//   - the CLUSTER-WIDE scan, through cluster.Node.LabelVertices and
//     server.clusterLabels, which fans out per partition and concatenates
//     every share into one slice on the coordinator. Streaming that needs a
//     streaming ScanLabel RPC and a change to exec.VertexScanner's
//     signature; it is a named follow-up, not an oversight.
//   - callers that genuinely want the whole set at once and know the label
//     is small.
//
// Prefer LabelCursor for anything that scans.
func (x *Txn) LabelVertices(pid uint32, label uint16) ([]uint64, error) {
	prefix := LabelIndexPrefix(pid, label)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false // label-index rows carry no value
	it := x.t.NewIterator(opts)
	defer it.Close()
	var out []uint64
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		out = append(out, binary.BigEndian.Uint64(it.Item().Key()[HdrLen+2:]))
	}
	return out, nil
}

// ErrStopScan ends a scan early. It is not a failure: ScanFrom returns it
// unwrapped so a caller can tell "I stopped" from "it broke".
var ErrStopScan = errors.New("kv: scan stopped")

// ScanFrom calls fn for each key/value under prefix, starting at seek.
//
// The seek is what makes an MVCC read one lookup instead of a full version
// scan: keys carry complemented timestamps, so seeking to the read
// timestamp lands on the newest visible version and the caller stops there.
func (x *Txn) ScanFrom(prefix, seek []byte, fn func(k, v []byte) error) error {
	if seek == nil {
		// nil means "the prefix's start" to mergeIter; to Badger a nil
		// seek is the empty key, which is the same place under a prefix.
		seek = []byte{}
	}
	return x.scan(prefix, seek, fn)
}

// ScanPrefix calls fn for every key/value pair under prefix, in key order.
// The slices passed to fn are copies and remain valid after it returns.
func (x *Txn) ScanPrefix(prefix []byte, fn func(k, v []byte) error) error {
	return x.scan(prefix, nil, fn)
}

// scan is ScanFrom and ScanPrefix: a merged walk (see SetOverlay) from
// seek, or from the prefix's start when seek is nil.
func (x *Txn) scan(prefix, seek []byte, fn func(k, v []byte) error) error {
	m := newMergeIter(x.t, prefix, true, x.overlay)
	defer m.close()
	rec := x.newScanRecorder()
	for m.seek(seek); m.valid; m.next() {
		v, err := m.value()
		if err != nil {
			return err
		}
		k := append([]byte(nil), m.key()...)
		rec.visit(k, v)
		if err := fn(k, v); err != nil {
			x.recordScan(rec, prefix, seek, false)
			return err
		}
	}
	x.recordScan(rec, prefix, seek, true)
	return nil
}

// Degree-source counters (TagStats sub-keys 5 and 6): how many DISTINCT
// vertices have at least one out-edge / in-edge of a given type.
//
// They exist so the planner can tell the two directions apart. Without
// them average degree is edges/vertices in both directions, which is the
// same number twice, and "expand in the cheaper direction" has no signal to
// act on — a `(:Person)-[:IS_LOCATED_IN]->(:Country)` expansion looks
// equally cheap from either end even though one side fans out by five and
// the other by tens of thousands.
//
// They are exact but not incremental: SetEdge cannot tell whether a source
// is new for an edge type without a read per write, so they are recomputed
// by the snapshot rebuild, which already scans the whole adjacency.
func OutSourceCountKey(pid uint32, etype uint16) []byte { return degreeKey(pid, 5, etype) }
func InSourceCountKey(pid uint32, etype uint16) []byte  { return degreeKey(pid, 6, etype) }

func degreeKey(pid uint32, sub uint16, etype uint16) []byte {
	k := make([]byte, HdrLen+2+2)
	PutStatsHdr(k, pid, sub)
	binary.BigEndian.PutUint16(k[HdrLen+2:], etype)
	return k
}

// SetCounter overwrites a statistics counter with an exact value.
func (x *Txn) SetCounter(key []byte, n uint64) error {
	return x.Set(key, binary.BigEndian.AppendUint64(nil, n))
}

// ForEachOutSourceCount calls fn for every recorded out-degree source count.
func (x *Txn) ForEachOutSourceCount(pid uint32, fn func(etype uint16, n uint64) error) error {
	return x.scanCounters(pid, 5, fn)
}

// ForEachInSourceCount calls fn for every recorded in-degree source count.
func (x *Txn) ForEachInSourceCount(pid uint32, fn func(etype uint16, n uint64) error) error {
	return x.scanCounters(pid, 6, fn)
}

// VertexCount reports how many vertices this partition has allocated. It
// reads the vertex-id counter, so it counts vertices once regardless of how
// many labels each carries.
func (x *Txn) VertexCount(pid uint32) (uint64, error) {
	return x.counter(NextVertexIDKey(pid))
}

// LatestVersion reports the timestamp of key's newest version visible to
// this transaction, tombstones included: a delete is a version, and a
// conflict check must see it. found is false when the key has never been
// written, or every version is below the discard point.
// Managed stores only.
func (x *Txn) LatestVersion(key []byte) (ts uint64, found bool, err error) {
	if !x.managed {
		return 0, false, ErrUnmanaged
	}
	return x.latestVersion(key)
}

// latestVersion is LatestVersion without the mode guard. On an unmanaged
// store the version is Badger's own commit timestamp, comparable with the
// read timestamp of a transaction on the same store -- which is all
// CommitTxn asks of it.
func (x *Txn) latestVersion(key []byte) (ts uint64, found bool, err error) {
	opts := badger.DefaultIteratorOptions
	opts.AllVersions = true
	opts.PrefetchValues = false
	it := x.t.NewIterator(opts)
	defer it.Close()
	it.Seek(key)
	if !it.Valid() || !bytes.Equal(it.Item().Key(), key) {
		return 0, false, nil
	}
	return it.Item().Version(), true, nil
}

// dropCounter subtracts one from a statistics counter, never below zero.
func (x *Txn) dropCounter(key []byte) error {
	n, err := x.counter(key)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	return x.Set(key, binary.BigEndian.AppendUint64(nil, n-1))
}

// AddLabel gives a vertex a label. Idempotent: the label-index row is
// written and the cardinality bumped only if the vertex lacked the label.
func (x *Txn) AddLabel(pid uint32, vid uint64, label uint16) error {
	key := LabelIndexKey(pid, label, vid)
	if _, err := x.Get(key); err == nil {
		return nil
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	if err := x.Set(key, nil); err != nil {
		return err
	}
	return x.bumpCounter(LabelCardinalityKey(pid, label))
}

// RemoveLabel takes a label off a vertex. Idempotent: the cardinality drops
// only if the vertex carried the label.
func (x *Txn) RemoveLabel(pid uint32, vid uint64, label uint16) error {
	key := LabelIndexKey(pid, label, vid)
	if _, err := x.Get(key); errors.Is(err, ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	if err := x.Delete(key); err != nil {
		return err
	}
	return x.dropCounter(LabelCardinalityKey(pid, label))
}

// vertexPropPrefix covers every property row of one vertex.
func vertexPropPrefix(pid uint32, vid uint64) []byte {
	k := make([]byte, HdrLen+8)
	putHdr(k, pid, TagVertexProp)
	binary.BigEndian.PutUint64(k[HdrLen:], vid)
	return k
}

// DeleteVertex removes the stub, every label-index row and every property
// row of a vertex, decrementing each label's cardinality. It does not touch
// adjacency: the caller decides between refusing and detaching.
func (x *Txn) DeleteVertex(pid uint32, vid uint64) error {
	// Collect first: deleting while iterating a Badger txn is not safe.
	var labels []uint16
	err := x.ForEachLabelCount(pid, func(label uint16, _ uint64) error {
		_, err := x.Get(LabelIndexKey(pid, label, vid))
		switch {
		case err == nil:
			labels = append(labels, label)
			return nil
		case errors.Is(err, ErrNotFound):
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	for _, l := range labels {
		if err := x.RemoveLabel(pid, vid, l); err != nil {
			return err
		}
	}
	var props [][]byte
	if err := x.ScanPrefix(vertexPropPrefix(pid, vid), func(k, _ []byte) error {
		props = append(props, k)
		return nil
	}); err != nil {
		return err
	}
	for _, k := range props {
		if err := x.Delete(k); err != nil {
			return err
		}
	}
	return x.Delete(VertexStubKey(pid, vid))
}

// DeleteEdgeOut removes the forward half of an edge, mirroring SetEdgeOut:
// the edge-type counter drops only if the row existed, so a replayed delete
// does not under-count.
func (x *Txn) DeleteEdgeOut(pid uint32, src uint64, etype uint16, dst, seq uint64) error {
	key := AdjOutKey(pid, src, etype, dst, seq)
	if _, err := x.Get(key); errors.Is(err, ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	if err := x.Delete(key); err != nil {
		return err
	}
	x.touched = append(x.touched, src)
	return x.dropCounter(EdgeTypeCountKey(pid, etype))
}

// DeleteEdgeIn removes the reverse half of an edge, mirroring SetEdgeIn:
// no counter, idempotent.
func (x *Txn) DeleteEdgeIn(pid uint32, dst uint64, etype uint16, src, seq uint64) error {
	if err := x.Delete(AdjInKey(pid, dst, etype, src, seq)); err != nil {
		return err
	}
	x.touched = append(x.touched, dst)
	return nil
}

// VertexEdges calls fn for every edge row held by vid, out-rows first then
// in-rows, with the far endpoint as other. The rows are collected before fn
// runs, so fn may delete them.
func (x *Txn) VertexEdges(pid uint32, vid uint64, fn func(out bool, etype uint16, other, seq uint64) error) error {
	type row struct {
		out        bool
		etype      uint16
		other, seq uint64
	}
	var rows []row
	for _, tag := range []Tag{TagAdjOut, TagAdjIn} {
		prefix := make([]byte, HdrLen+8)
		putHdr(prefix, pid, tag)
		binary.BigEndian.PutUint64(prefix[HdrLen:], vid)
		err := x.ScanPrefix(prefix, func(k, _ []byte) error {
			if len(k) != AdjKeyLen {
				return fmt.Errorf("kv: malformed adjacency key (%d bytes)", len(k))
			}
			rows = append(rows, row{
				out:   tag == TagAdjOut,
				etype: binary.BigEndian.Uint16(k[13:]),
				other: binary.BigEndian.Uint64(k[15:]),
				seq:   binary.BigEndian.Uint64(k[23:]),
			})
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, r := range rows {
		if err := fn(r.out, r.etype, r.other, r.seq); err != nil {
			return err
		}
	}
	return nil
}

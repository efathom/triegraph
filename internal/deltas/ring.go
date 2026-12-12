// Package deltas is the change feed: a byte-bounded ring per partition of
// edge changes, feature-row changes and topology events, fed from the
// apply path, read by SubscribeDeltas (design 2026-09-12 §6, 2026-11-28
// §5.1).
package deltas

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"unsafe"
)

// Kind says which of Entry's field groups is meaningful.
type Kind uint8

const (
	// KindEdge is the zero kind so an Entry written before features
	// existed (and every edge literal in tests) still means an edge.
	KindEdge Kind = iota
	KindFeature
	KindTopology
)

// TopologyKind mirrors cluster.TopologyKind value for value. deltas does
// not import cluster (the server converts), so the values are kept equal
// by hand and pinned by the server's conversion test.
type TopologyKind uint8

const (
	TopologySplit      TopologyKind = iota + 1 // on the parent: Other = new pid, At = split vid
	TopologyBorn                               // on the child:  Other = parent,  At = split vid
	TopologyMergedFrom                         // on the acceptor: Other = donor
	TopologyMergedInto                         // on the donor:    Other = acceptor
)

// Entry is one change at a store timestamp. Kind says which fields mean
// something. The fields are ordered by size, not by kind, so an entry is
// 80 bytes rather than 104: rings hold millions of them.
type Entry struct {
	TS   uint64
	Src  uint64 // KindEdge
	Dst  uint64 // KindEdge
	VID  uint64 // KindFeature
	At   uint64 // KindTopology
	Row  []byte // KindFeature; nil when Del
	Dims uint32 // KindFeature; 0 when Del
	// Other is the partition on the other side of a split or merge.
	Other uint32 // KindTopology
	EType uint16 // KindEdge
	Prop  uint16 // KindFeature
	Kind  Kind
	// Del is an edge deleted (KindEdge) or a feature row gone
	// (KindFeature).
	Del   bool
	DType uint8        // KindFeature: exec.VecDType; 0 when Del
	Topo  TopologyKind // KindTopology
}

// EntryBytes is what an entry costs against the ring's bound before its
// row: the struct's real size, so the bound is the memory the ring holds
// whether it carries edges or feature rows.
const EntryBytes = int(unsafe.Sizeof(Entry{}))

func (e *Entry) cost() int { return EntryBytes + len(e.Row) }

// DefaultCapacityBytes is a ring's bound when none is given. It is per
// partition, and a ring holds what it is given until it laps: a node
// hosting many partitions with feature groups can fill every ring, so the
// product of this and the partition count is the worst case in memory.
// 64 MiB keeps that to a few GiB for a typical node while still holding
// minutes of feature churn; raise it (triegraphd --delta-ring-bytes) where
// subscribers fall further behind than that, at a ring's cost per
// partition. An edge-only partition rarely fills it, but a feature-heavy
// one can.
const DefaultCapacityBytes = 64 << 20

// Undated is a Reset timestamp for a loss whose time could not be read:
// everything applied before now is lost, whenever that was.
const Undated = ^uint64(0)

// Ring keeps the newest entries up to a byte bound, plus L: the time
// through which the partition has applied everything. A subscriber older
// than what the ring holds cannot be caught up from here; it is told to
// resync.
//
// The bound is bytes, not entries, because a feature row is hundreds of
// bytes where an edge is a few words.
type Ring struct {
	mu    sync.Mutex
	cond  *sync.Cond
	buf   []Entry // held entries are buf[start:]
	start int
	bytes int // cost of buf[start:]
	cap   int
	// newestTS is L: no entry yet to come has TS <= it. It moves with
	// every batch, including a close that records nothing, which is how a
	// reader learns that an idle partition has missed nothing.
	newestTS uint64
	// evictedTS is the timestamp of the newest change the ring no longer
	// holds: an entry evicted, or -- set by Reset -- everything that
	// happened before the ring existed or before a snapshot replaced the
	// partition's state wholesale. A subscriber asking since an older
	// timestamp has missed something.
	evictedTS uint64
	evicted   bool
	// losses counts every loss, and every dating of an undated one. A loss
	// below evictedTS leaves evictedTS where it was, so only this tells a
	// reader that has already reported a loss that there is a new one.
	losses uint64
	notify func() // the hub's broadcast, when there is one
}

func NewRing(capacityBytes int) *Ring {
	if capacityBytes <= 0 {
		capacityBytes = DefaultCapacityBytes
	}
	r := &Ring{cap: capacityBytes}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// Append records entries, in any TS order, and advances L to the newest
// of them: L follows the entries, as on a store that reports none. The
// ring keeps entries in TS order, equal timestamps in arrival order.
func (r *Ring) Append(es []Entry) {
	if len(es) == 0 {
		return
	}
	r.apply(es, 0)
}

// apply records es and raises L to l, under one lock, so a reader never
// sees L past an entry it has not been shown. l == 0 is a store that
// reports no L: then L follows the entries. Otherwise an entry may be
// above l -- a write applied while a transaction's lock holds L back --
// and is withheld from readers until L reaches it; and an entry may be
// below entries already held -- that transaction's commit, at commit_ts --
// and is inserted in TS order. It is never at or below L -- the lock held L
// below it -- so no cursor has passed it.
func (r *Ring) apply(es []Entry, l uint64) {
	r.mu.Lock()
	lo, hi := es[0].TS, es[0].TS
	for i := range es {
		lo, hi = min(lo, es[i].TS), max(hi, es[i].TS)
	}
	r.date(lo)
	added := 0
	for i := range es {
		if r.push(es[i]) {
			added++
		}
	}
	r.order(added)
	if l == 0 {
		l = hi
	}
	r.newestTS = max(r.newestTS, l)
	r.mu.Unlock()
	r.wake()
}

// order puts the last n entries, just pushed in arrival order, into TS
// order with the rest: the new run is stably sorted, then merged with the
// held entries newer than its oldest. The common case -- a batch newer
// than everything held -- moves nothing. Caller holds mu.
func (r *Ring) order(n int) {
	n = min(n, len(r.buf)-r.start) // eviction may have taken some
	if n == 0 {
		return
	}
	end := len(r.buf)
	tail := r.buf[end-n:]
	slices.SortStableFunc(tail, func(a, b Entry) int { return cmp.Compare(a.TS, b.TS) })
	head := r.buf[r.start : end-n]
	if len(head) == 0 || head[len(head)-1].TS <= tail[0].TS {
		return
	}
	// Held entries at the new run's oldest TS stay before it: arrival order.
	p, _ := slices.BinarySearchFunc(head, tail[0].TS+1, func(e Entry, ts uint64) int { return cmp.Compare(e.TS, ts) })
	moved := slices.Clone(head[p:])
	// Writing at w never overtakes the unread new entry at end-n+j: w is
	// start+p+i+j and len(head) = p+len(moved) > p+i while moved remains.
	i, j, w := 0, 0, r.start+p
	for i < len(moved) && j < n {
		if moved[i].TS <= r.buf[end-n+j].TS {
			r.buf[w] = moved[i]
			i++
		} else {
			r.buf[w] = r.buf[end-n+j]
			j++
		}
		w++
	}
	copy(r.buf[w:], moved[i:]) // a remaining new run is already in place
}

// push appends one entry, evicting the oldest until it fits. An entry
// larger than the whole ring is evicted at once: holding it would break
// the bound, and its loss is reported like any other.
//
// It reports whether e was appended; order then moves it into place.
// Eviction takes the oldest held entry first, which a run not yet ordered
// can leave slightly out of TS order; its loss is reported either way.
func (r *Ring) push(e Entry) bool {
	c := e.cost()
	for r.bytes+c > r.cap && r.start < len(r.buf) {
		r.evictOldest()
	}
	if c > r.cap {
		r.markLost(e.TS)
		return false
	}
	r.buf = append(r.buf, e)
	r.bytes += c
	return true
}

func (r *Ring) evictOldest() {
	e := &r.buf[r.start]
	r.markLost(e.TS)
	r.bytes -= e.cost()
	*e = Entry{} // let the row go
	r.start++
	// Compact once the dead prefix is most of the buffer, so the slice
	// does not grow without bound while entries cycle through it.
	if r.start >= 1024 && r.start*2 >= len(r.buf) {
		n := copy(r.buf, r.buf[r.start:])
		clear(r.buf[n:])
		r.buf, r.start = r.buf[:n], 0
	}
}

func (r *Ring) markLost(ts uint64) {
	r.evictedTS = max(r.evictedTS, ts)
	r.evicted = true
	r.losses++
}

func (r *Ring) wake() {
	r.cond.Broadcast()
	if r.notify != nil {
		r.notify()
	}
}

// Reset marks everything at or before ts as lost: the ring was born at ts
// (a process start, a split creating the partition), or the partition's
// state was replaced at ts by a Raft snapshot whose rows never went
// through the apply path. Entries at or before ts are dropped, since the
// installed state supersedes them; newer ones are kept, so a listener
// registered before the reset loses nothing that landed in between. L is
// left alone: a reset dates a loss, it promises nothing about what comes
// next.
//
// ts may be Undated when the time cannot be read. The loss then
// resyncs every cursor until the next batch dates it (see date).
func (r *Ring) Reset(ts uint64) {
	r.mu.Lock()
	for r.start < len(r.buf) && r.buf[r.start].TS <= ts {
		e := &r.buf[r.start]
		r.bytes -= e.cost()
		*e = Entry{}
		r.start++
	}
	if r.start == len(r.buf) {
		r.buf, r.start = r.buf[:0], 0
	}
	// A dated reset dates an undated loss: everything through ts is lost
	// either way, and leaving Undated for the next batch to date would
	// put the loss one short of ts when that batch is the reset's own.
	if ts != Undated && r.evicted && r.evictedTS == Undated {
		r.evictedTS = ts
	}
	r.markLost(ts)
	r.mu.Unlock()
	r.wake()
}

// date gives an Undated loss its time when the first batch after it
// lands at ts: a batch is newer than every one before it, so everything
// the ring missed is at or before ts-1. A cursor can then skip the loss;
// left Undated, a cursor moved past it could never be reached by anything
// that follows. The exception is a direct transaction's commit, reported
// at its commit_ts: below writes applied while it held its lock, which a
// loss dated by it ends short of. Caller holds mu.
func (r *Ring) date(ts uint64) {
	if r.evicted && r.evictedTS == Undated && ts > 0 {
		r.evictedTS = ts - 1
		r.losses++
	}
}

// advance raises L with no entry: a close, or a batch that changed
// nothing the ring records.
func (r *Ring) advance(l uint64) {
	r.mu.Lock()
	r.date(l)
	moved := l > r.newestTS
	r.newestTS = max(r.newestTS, l)
	r.mu.Unlock()
	if moved {
		r.wake()
	}
}

// Since returns entries with since < TS <= L, oldest first, whether since
// predates what the ring holds (resync: the subscriber has missed
// changes), and the TS to continue from, never past L. At most about
// maxBytes of entries, except that a timestamp's entries are never split
// across two calls: the cursor is a timestamp, so a split batch would be
// skipped by the next call. When everything through L is returned, next is
// L, since nothing at or before L can still arrive; an entry above L is
// withheld, since one below it still can.
func (r *Ring) Since(since uint64, maxBytes int) ([]Entry, bool, uint64) {
	es, resync, next, _ := r.SinceCountingLosses(since, maxBytes)
	return es, resync, next
}

// SinceCountingLosses is Since, plus the ring's loss count read under the
// same lock: a reader that reported a resync at one count need not report
// it again while the count is unchanged, and must once it moves -- even
// when EvictedTS has not, because the new loss is below it.
func (r *Ring) SinceCountingLosses(since uint64, maxBytes int) ([]Entry, bool, uint64, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	resync := r.evicted && since < r.evictedTS
	var out []Entry
	next, size := since, 0
	for i := r.start; i < len(r.buf); i++ {
		e := r.buf[i]
		if e.TS <= since {
			continue
		}
		if e.TS > r.newestTS {
			break
		}
		if size >= maxBytes && e.TS != next {
			return out, resync, next, r.losses
		}
		out = append(out, e)
		size += e.cost()
		next = e.TS
	}
	return out, resync, max(next, r.newestTS), r.losses
}

// EvictedTS is the timestamp through which entries have been lost, 0 if
// none have.
func (r *Ring) EvictedTS() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evictedTS
}

// NewestTS is L: no future entry has TS <= this.
func (r *Ring) NewestTS() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.newestTS
}

// Bytes is what the ring holds against its bound.
func (r *Ring) Bytes() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bytes
}

// Wait blocks until L passes after -- an entry newer than after exists,
// or time on the partition has moved past it -- or ctx ends.
func (r *Ring) Wait(ctx context.Context, after uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	stop := context.AfterFunc(ctx, func() {
		r.mu.Lock()
		r.cond.Broadcast()
		r.mu.Unlock()
	})
	defer stop()
	for ctx.Err() == nil {
		if r.newestTS > after {
			return nil
		}
		r.cond.Wait()
	}
	return ctx.Err()
}

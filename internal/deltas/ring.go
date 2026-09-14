// Package deltas is the structural change feed: a bounded ring of
// adjacency changes per partition, fed from the apply path, read by
// SubscribeDeltas (design 2026-09-12, §6).
package deltas

import (
	"context"
	"slices"
	"sync"

	"triegraph/internal/kv"
)

// Entry is one adjacency change at a store timestamp.
type Entry struct {
	TS, Src, Dst uint64
	EType        uint16
	Del          bool
}

// Ring keeps the last capacity entries. A subscriber older than the tail
// cannot be caught up from here; it is told to resync.
//
// The buffer grows geometrically to capacity rather than being allocated
// up front: a million 32-byte entries per partition is real memory, and
// most partitions never see that many changes between subscribers.
type Ring struct {
	mu       sync.Mutex
	cond     *sync.Cond
	buf      []Entry
	capacity int
	head     int // next write position
	n        int // entries held
	// evictedTS is the timestamp of the newest change the ring no longer
	// holds: an entry overwritten, or -- set by Reset -- everything that
	// happened before the ring existed or before a snapshot replaced the
	// partition's state wholesale. A subscriber asking since an older
	// timestamp has missed something.
	evictedTS uint64
	evicted   bool
	notify    func() // the hub's broadcast, when there is one
}

const ringInitial = 1024

func NewRing(capacity int) *Ring {
	if capacity <= 0 {
		capacity = 1 << 20
	}
	r := &Ring{buf: make([]Entry, min(ringInitial, capacity)), capacity: capacity}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// Append records entries, oldest first. Entries must arrive in
// non-decreasing TS order, which the apply path guarantees.
func (r *Ring) Append(es []Entry) {
	if len(es) == 0 {
		return
	}
	r.mu.Lock()
	for _, e := range es {
		if r.n == len(r.buf) && len(r.buf) < r.capacity {
			r.grow()
		}
		if r.n == len(r.buf) {
			r.evictedTS = r.buf[r.head].TS
			r.evicted = true
		} else {
			r.n++
		}
		r.buf[r.head] = e
		r.head = (r.head + 1) % len(r.buf)
	}
	r.mu.Unlock()
	r.cond.Broadcast()
	if r.notify != nil {
		r.notify()
	}
}

// Reset marks everything at or before ts as lost: the ring was born at ts
// (a process start, with the partition's history applied before it), or
// the partition's state was replaced at ts by a Raft snapshot whose rows
// never went through the apply path. Entries held are dropped, since the
// installed state supersedes them.
func (r *Ring) Reset(ts uint64) {
	r.mu.Lock()
	r.n, r.head = 0, 0
	if ts > r.evictedTS {
		r.evictedTS = ts
	}
	r.evicted = true
	r.mu.Unlock()
	r.cond.Broadcast()
	if r.notify != nil {
		r.notify()
	}
}

// grow doubles the buffer, up to capacity, keeping the entries in order.
func (r *Ring) grow() {
	nb := make([]Entry, min(2*len(r.buf), r.capacity))
	tail := (r.head - r.n + len(r.buf)) % len(r.buf)
	for i := 0; i < r.n; i++ {
		nb[i] = r.buf[(tail+i)%len(r.buf)]
	}
	r.buf = nb
	r.head = r.n % len(nb)
}

// Since returns entries with TS > since, oldest first, whether since
// predates what the ring holds (resync: the subscriber has missed
// changes), and the TS to continue from. At most max entries, except that
// a timestamp's entries are never split across two calls: the cursor is
// a timestamp, so a split batch would be skipped by the next call.
func (r *Ring) Since(since uint64, max int) ([]Entry, bool, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	resync := r.evicted && since < r.evictedTS
	if r.n == 0 {
		return nil, resync, since
	}
	tail := (r.head - r.n + len(r.buf)) % len(r.buf)
	out := make([]Entry, 0, min(max, r.n))
	next := since
	for i := 0; i < r.n; i++ {
		e := r.buf[(tail+i)%len(r.buf)]
		if e.TS <= since {
			continue
		}
		if len(out) >= max && e.TS != next {
			break
		}
		out = append(out, e)
		next = e.TS
	}
	return out, resync, next
}

// EvictedTS is the timestamp through which entries have been lost, 0 if
// none have.
func (r *Ring) EvictedTS() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evictedTS
}

// Newest is the TS of the newest entry, 0 when empty.
func (r *Ring) Newest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.newestLocked()
}

func (r *Ring) newestLocked() uint64 {
	if r.n == 0 {
		return 0
	}
	return r.buf[(r.head-1+len(r.buf))%len(r.buf)].TS
}

// Wait blocks until an entry with TS > after exists or ctx ends.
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
		if r.newestLocked() > after {
			return nil
		}
		r.cond.Wait()
	}
	return ctx.Err()
}

// Hub is one Ring per partition, fed from cluster.Node.OnApply.
type Hub struct {
	capacity int
	mu       sync.Mutex
	cond     *sync.Cond
	rings    map[uint32]*Ring
	seq      uint64 // bumped on every append anywhere, for Wait
}

func NewHub(capacity int) *Hub {
	h := &Hub{capacity: capacity, rings: map[uint32]*Ring{}}
	h.cond = sync.NewCond(&h.mu)
	return h
}

// Ring returns pid's ring, creating an empty one on first use.
func (h *Hub) Ring(pid uint32) *Ring {
	h.mu.Lock()
	defer h.mu.Unlock()
	r, ok := h.rings[pid]
	if !ok {
		r = NewRing(h.capacity)
		r.notify = h.bump
		h.rings[pid] = r
	}
	return r
}

func (h *Hub) bump() {
	h.mu.Lock()
	h.seq++
	h.mu.Unlock()
	h.cond.Broadcast()
}

// Partitions lists the partitions that have a ring, ascending.
func (h *Hub) Partitions() []uint32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]uint32, 0, len(h.rings))
	for pid := range h.rings {
		out = append(out, pid)
	}
	sortU32(out)
	return out
}

// Wait blocks until some ring in cursors has an entry newer than its
// cursor, or ctx ends.
func (h *Hub) Wait(ctx context.Context, cursors map[uint32]uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	stop := context.AfterFunc(ctx, func() {
		h.mu.Lock()
		h.cond.Broadcast()
		h.mu.Unlock()
	})
	defer stop()
	for ctx.Err() == nil {
		for pid, after := range cursors {
			if r, ok := h.rings[pid]; ok && r.Newest() > after {
				return nil
			}
		}
		h.cond.Wait()
	}
	return ctx.Err()
}

// Reset is Ring.Reset for pid: born now with history through ts, or
// replaced by a snapshot at ts.
func (h *Hub) Reset(pid uint32, ts uint64) { h.Ring(pid).Reset(ts) }

// OnApply records every out-adjacency op in a batch. Only TagAdjOut: the
// in-edge row is the same edge seen from the other end.
func (h *Hub) OnApply(pid uint32, storeTS uint64, ops []kv.Op) {
	var es []Entry
	for _, op := range ops {
		if len(op.Key) != kv.AdjKeyLen || kv.Tag(op.Key[kv.PIDLen]) != kv.TagAdjOut {
			continue
		}
		_, _, src, etype, dst, _ := kv.ParseAdjKey(op.Key)
		es = append(es, Entry{TS: storeTS, Src: src, Dst: dst, EType: etype, Del: op.Delete})
	}
	if len(es) > 0 {
		h.Ring(pid).Append(es)
	}
}

func sortU32(xs []uint32) { slices.Sort(xs) }

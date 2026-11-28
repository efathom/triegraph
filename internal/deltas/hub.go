package deltas

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// Batch is one applied batch on one partition, as the hub needs it. It
// mirrors cluster.ApplyEvent; the server converts, so deltas stays below
// cluster in the import graph.
type Batch struct {
	PID uint32
	TS  uint64
	// Ops is nil for a topology or close batch.
	Ops []kv.Op
	// NewestTS is the partition's L after the batch, 0 when the store has
	// none (unmanaged): then L follows the entries.
	NewestTS uint64
	// Topology is set for split and merge batches only.
	Topology *Topology
}

// Topology is a split or merge seen from one of its partitions.
type Topology struct {
	Kind  TopologyKind
	Other uint32
	At    uint64
}

// vecShape is a feature property's element type and dimension, as last
// written.
type vecShape struct {
	dtype uint8
	dims  uint32
}

// Hub is one Ring per partition, fed from the apply path.
type Hub struct {
	capacity int
	mu       sync.Mutex
	cond     *sync.Cond
	rings    map[uint32]*Ring
	// features is, per partition, every property id seen with a vector
	// value. A delete op carries no value, so this is how a delete is
	// known to be a feature delete. Guarded by mu.
	features map[uint32]map[uint16]vecShape
}

func NewHub(capacityBytes int) *Hub {
	h := &Hub{capacity: capacityBytes, rings: map[uint32]*Ring{}, features: map[uint32]map[uint16]vecShape{}}
	h.cond = sync.NewCond(&h.mu)
	return h
}

// Ring returns pid's ring, creating an empty one on first use.
func (h *Hub) Ring(pid uint32) *Ring {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ringLocked(pid)
}

func (h *Hub) ringLocked(pid uint32) *Ring {
	r, ok := h.rings[pid]
	if !ok {
		r = NewRing(h.capacity)
		r.notify = h.bump
		h.rings[pid] = r
	}
	return r
}

func (h *Hub) bump() {
	// Under the lock, so a waiter is either still checking (and will see
	// the change) or parked in cond.Wait (and will be woken).
	h.mu.Lock()
	h.cond.Broadcast()
	h.mu.Unlock()
}

// Partitions lists the partitions that have a ring, ascending.
func (h *Hub) Partitions() []uint32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]uint32, 0, len(h.rings))
	for pid := range h.rings {
		out = append(out, pid)
	}
	slices.Sort(out)
	return out
}

// Wait blocks until some ring in cursors has an entry newer than its
// cursor or its L has passed it, or ctx ends. L alone counts: on an idle
// partition a close is the only news, and it means a subscriber at the
// cursor has missed nothing up to the new L.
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
			if r, ok := h.rings[pid]; ok && r.NewestTS() > after {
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

// Apply records one batch in its partition's ring and advances L.
//
// Topology is one entry, never the rows it moved: a split or merge
// changes no edge or feature in the graph, only where they live. A
// partition a split creates has no history under its id, so its ring is
// born at the split instead.
func (h *Hub) Apply(b Batch) {
	if t := b.Topology; t != nil {
		h.applyTopology(b, *t)
		return
	}
	h.mu.Lock()
	r := h.ringLocked(b.PID)
	es := h.entriesLocked(b)
	h.mu.Unlock()
	if len(es) == 0 {
		r.advance(b.NewestTS)
		return
	}
	r.apply(es, b.NewestTS)
}

func (h *Hub) applyTopology(b Batch, t Topology) {
	h.mu.Lock()
	r := h.ringLocked(b.PID)
	// What one side knew were features, the other now holds rows of: a
	// child gets its parent's, an acceptor its donor's. Without this a
	// delete of a vector written before the split goes unreported.
	switch t.Kind {
	case TopologyBorn, TopologyMergedFrom:
		h.learnLocked(b.PID, h.features[t.Other])
	}
	h.mu.Unlock()
	if t.Kind == TopologyBorn {
		r.Reset(b.TS)
		r.advance(b.NewestTS)
		return
	}
	r.apply([]Entry{{TS: b.TS, Kind: KindTopology, Topo: t.Kind, Other: t.Other, At: t.At}}, b.NewestTS)
}

func (h *Hub) learnLocked(pid uint32, from map[uint16]vecShape) {
	if len(from) == 0 {
		return
	}
	m := h.features[pid]
	if m == nil {
		m = map[uint16]vecShape{}
		h.features[pid] = m
	}
	for p, s := range from {
		if _, ok := m[p]; !ok {
			m[p] = s
		}
	}
}

// entriesLocked decodes a batch's ops. Edges are TagAdjOut only: the
// in-edge row is the same edge seen from the other end. A property op is
// a feature when its value is a vector -- the rule buildGroups uses -- or
// when it deletes a property this partition has seen as a vector.
func (h *Hub) entriesLocked(b Batch) []Entry {
	var es []Entry
	for _, op := range b.Ops {
		if len(op.Key) <= kv.PIDLen {
			continue
		}
		switch kv.Tag(op.Key[kv.PIDLen]) {
		case kv.TagAdjOut:
			if len(op.Key) != kv.AdjKeyLen {
				continue
			}
			_, _, src, etype, dst, _ := kv.ParseAdjKey(op.Key)
			es = append(es, Entry{TS: b.TS, Src: src, Dst: dst, EType: etype, Del: op.Delete})
		case kv.TagVertexProp:
			if e, ok := h.featureLocked(b.PID, b.TS, op); ok {
				es = append(es, e)
			}
		}
	}
	return es
}

func (h *Hub) featureLocked(pid uint32, ts uint64, op kv.Op) (Entry, bool) {
	if len(op.Key) != kv.PropKeyLen {
		return Entry{}, false
	}
	vid := binary.BigEndian.Uint64(op.Key[kv.HdrLen:])
	prop := binary.BigEndian.Uint16(op.Key[kv.HdrLen+8:])
	if op.Delete {
		s, ok := h.features[pid][prop]
		if !ok {
			return Entry{}, false
		}
		return Entry{TS: ts, Kind: KindFeature, VID: vid, Prop: prop, DType: s.dtype, Dims: s.dims, Del: true}, true
	}
	if len(op.Val) == 0 || op.Val[0] != exec.VectorTag {
		return Entry{}, false
	}
	v, err := exec.DecodeValue(op.Val)
	if err != nil {
		return Entry{}, false // malformed: not a feature, as buildGroups treats it
	}
	dt, dims, data, ok := v.AsVector()
	if !ok {
		return Entry{}, false
	}
	s := vecShape{dtype: uint8(dt), dims: uint32(dims)}
	h.learnLocked(pid, map[uint16]vecShape{prop: s})
	h.features[pid][prop] = s
	// AsVector copies out of the decoded value, so the row is the hub's
	// own and outlives the op, which belongs to the state machine.
	return Entry{TS: ts, Kind: KindFeature, VID: vid, Prop: prop, DType: s.dtype, Dims: s.dims, Row: data}, true
}

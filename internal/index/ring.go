package index

import (
	"fmt"
	"sort"
	"sync/atomic"

	"triegraph/internal/arena"
)

// Ring is the Tier-1 immutable adjacency snapshot (spec §4.3). It is
// rebuilt at compaction boundaries and read concurrently by LTJ cursors,
// samplers and analytics, so it is allocated once in an arena and never
// mutated.
//
// The Ring owns its arena. Every cursor it hands out takes its own pin and
// releases it on Close, so a snapshot swapped out from under a running
// query stays mapped until that query's last cursor is done — which is what
// makes RebuildSnapshot safe to call while readers are in flight.
//
// M1 stores explicit sorted runs. The eBWT encoding of The Ring (SIGMOD
// 2021) replaces the dsts region without changing this cursor surface.
type Ring struct {
	a      *arena.Arena
	runs   []runEntry
	base   uint32 // arena offset of the dsts region
	edges  int
	closed atomic.Bool
}

type runEntry struct {
	key      uint64
	off, len uint32
}

// vidBits caps a vertex id so direction and edge type fit in the run key:
// | dir:1 | etype:16 | vid:47 |.
const vidBits = 47

const vidMask = 1<<vidBits - 1

// MaxRingVID is the largest vertex id a Ring can represent. Ids above it
// are rejected at Build rather than silently aliased onto another vertex.
const MaxRingVID = vidMask

// runKey packs (direction, etype, vid) into one sortable key.
func runKey(out bool, etype uint16, vid uint64) uint64 {
	var d uint64
	if out {
		d = 1
	}
	return d<<63 | uint64(etype)<<vidBits | (vid & vidMask)
}

// RingBuilder accumulates edges then writes one immutable snapshot.
type RingBuilder struct {
	out map[uint64][]uint64 // runKey -> dsts
	in  map[uint64][]uint64
	n   int
	max uint64 // largest vid seen, checked against MaxRingVID at Build
}

func (b *RingBuilder) Add(src uint64, etype uint16, dst uint64) {
	if b.out == nil {
		b.out = map[uint64][]uint64{}
		b.in = map[uint64][]uint64{}
	}
	if src > b.max {
		b.max = src
	}
	if dst > b.max {
		b.max = dst
	}
	outKey := runKey(true, etype, src)
	inKey := runKey(false, etype, dst)
	b.out[outKey] = append(b.out[outKey], dst)
	b.in[inKey] = append(b.in[inKey], src)
	b.n++
}

// Edges reports how many edges have been added.
func (b *RingBuilder) Edges() int { return b.n }

// Build writes the snapshot into a freshly mapped arena that the returned
// Ring owns.
//
// The arena is deliberately not taken from a shared pool: Build seals what
// it writes into, and a sealed segment rejects every later allocation — a
// pooled arena would make the second snapshot rebuild fail with
// "arena: sealed".
func (b *RingBuilder) Build() (*Ring, error) {
	if b.max > MaxRingVID {
		return nil, fmt.Errorf("index: ring: vertex id %d exceeds the %d-bit run key (max %d)",
			b.max, vidBits, uint64(MaxRingVID))
	}

	keys := make([]uint64, 0, len(b.out)+len(b.in))
	for k := range b.out {
		keys = append(keys, k)
	}
	for k := range b.in {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	// Total dsts after dedup decides the allocation size.
	runs := make([]runEntry, 0, len(keys))
	values := make([][]uint64, 0, len(keys))
	total := 0
	for _, k := range keys {
		src := b.out[k]
		if k>>63 == 0 {
			src = b.in[k]
		}
		v := sortUnique(src)
		runs = append(runs, runEntry{key: k, len: uint32(len(v))})
		values = append(values, v)
		total += len(v)
	}

	// An empty builder seals nothing: arena.New substitutes a 64 MiB default
	// for a zero size, so without this early return every empty snapshot
	// would hold a 64 MiB mapping behind zero runs.
	if total == 0 {
		return &Ring{runs: runs, edges: b.n}, nil
	}

	a, err := arena.New("ring", total*8)
	if err != nil {
		return nil, err
	}
	off, err := a.Alloc(total * 8)
	if err != nil {
		_ = a.Close()
		return nil, err
	}
	view := a.Uint64s(off, total)
	at := 0
	for i, v := range values {
		runs[i].off = uint32(at)
		copy(view[at:], v)
		at += len(v)
	}
	a.Seal()
	return &Ring{a: a, runs: runs, base: off, edges: b.n}, nil
}

func sortUnique(v []uint64) []uint64 {
	if len(v) == 0 {
		return nil
	}
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	out := v[:1]
	for _, x := range v[1:] {
		if x != out[len(out)-1] {
			out = append(out, x)
		}
	}
	return out
}

func (r *Ring) Edges() int { return r.edges }

// Close drops the Ring's own reference to its arena. The mapping survives
// until every cursor still holding a pin has closed, so it is safe to close
// a snapshot that a running query is reading. Idempotent and safe to call
// from any goroutine.
//
// An empty Ring holds no arena (Build skips the mapping when there is
// nothing to store), so Close is a no-op there rather than a nil dereference.
func (r *Ring) Close() {
	if r.a == nil {
		return
	}
	if r.closed.CompareAndSwap(false, true) {
		_ = r.a.Close()
	}
}

// OutEtypes returns the distinct edge types that have at least one out-run,
// ascending. A walk table covers one edge type, so a consumer that must cover
// the whole snapshot has to learn which types are actually in it rather than
// guessing from the catalog -- a type the catalog knows about but this
// snapshot has no edges for would cost an empty table, and a type the catalog
// has forgotten would be missed entirely.
func (r *Ring) OutEtypes() []uint16 {
	seen := map[uint16]bool{}
	var out []uint16
	for _, e := range r.runs {
		if e.key>>63 != 1 || e.len == 0 {
			continue
		}
		et := uint16(e.key >> vidBits)
		if !seen[et] {
			seen[et] = true
			out = append(out, et)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// OutVertices yields every vertex that has an out-run for etype, in run-key
// order (which for a fixed etype is ascending vertex id).
//
// It exists so a consumer that must visit the whole snapshot -- the walk-table
// build in particular -- can enumerate the vertices the Ring actually holds
// rather than being handed a candidate list from somewhere else. A list from
// elsewhere goes stale against the snapshot, and a walk table sampled from
// vertices the Ring does not have is a table full of entries whose only
// possible answer is a teleport.
//
// yield returning false stops the enumeration.
func (r *Ring) OutVertices(etype uint16, yield func(vid uint64) bool) {
	for _, e := range r.runs {
		if e.key>>63 != 1 || uint16(e.key>>vidBits) != etype || e.len == 0 {
			continue
		}
		if !yield(e.key & vidMask) {
			return
		}
	}
}

func (r *Ring) Out(src uint64, etype uint16) Cursor { return r.cursor(runKey(true, etype, src)) }
func (r *Ring) In(dst uint64, etype uint16) Cursor  { return r.cursor(runKey(false, etype, dst)) }

// RunView is a pinned, zero-copy view of one run's sorted keys. It holds
// exactly one arena pin for its whole life; Release drops it.
//
// A view must not be used after Release: the mapping it points into may be
// torn down by then. Release is idempotent, so an evicting cache can call
// it without tracking whether it already did.
type RunView struct {
	a        *arena.Arena
	keys     []uint64
	released bool
}

func (v *RunView) Len() int { return len(v.keys) }

// At returns the i'th key. It panics on an out-of-range index, matching the
// arena view accessors: an out-of-range adjacency index is a caller bug,
// and returning a zero vertex id instead would route a random walk to
// vertex 0 and quietly bias the estimate.
func (v *RunView) At(i int) uint64 { return v.keys[i] }

// Release drops the pin. Idempotent.
func (v *RunView) Release() {
	if v.released {
		return
	}
	v.released = true
	if v.a != nil {
		v.a.Unpin()
	}
}

// Released reports whether this view has dropped its pin. It exists so a
// consumer that memoizes views can assert its own release discipline: an
// under-release is invisible from the outside, because the mapping simply
// stays alive, so a leaked pin cannot be detected by reading through it.
func (v *RunView) Released() bool { return v.released }

// OutRun returns a random-access view of vid's out-adjacency for one edge
// type, for O(1) uniform sampling (spec §10.2).
//
// ok is false when no such run exists, and also when the pin cannot be
// taken because the Ring outlived its last reference -- never a view into
// unmapped memory, mirroring the guard in cursor(). The two cases are not
// distinguished: both mean "this Ring cannot answer", and every caller's
// response is the same, to read the vertex some other way.
func (r *Ring) OutRun(vid uint64, etype uint16) (*RunView, bool) {
	e, found := r.entry(runKey(true, etype, vid))
	if !found || e.len == 0 {
		return nil, false
	}
	if !r.a.Pin() {
		return nil, false
	}
	return &RunView{a: r.a, keys: r.a.Uint64s(r.base+e.off*8, int(e.len))}, true
}

// OutRunLen reports a run's length without taking a pin. It exists so a
// caller deciding WHETHER to use the fast path (does exactly one edge type
// contribute? does the delta run overlap?) can probe several runs without
// the pin churn of opening and releasing a view for each.
func (r *Ring) OutRunLen(vid uint64, etype uint16) int {
	e, found := r.entry(runKey(true, etype, vid))
	if !found {
		return 0
	}
	return int(e.len)
}

// OutEdges reports the deduplicated out-edge count: the sum of run lengths
// over OUT runs only.
//
// Build emits a run for every key in BOTH the out and the in map, so
// summing every run gives exactly twice this number. Edges() answers a
// different question -- how many Adds the builder saw, parallel edges and
// all -- and the FORA autotune needs this one, because Equation 10's r_max
// is 1/sqrt(m*W) with m the deduplicated edge count.
func (r *Ring) OutEdges() int {
	n := 0
	for _, e := range r.runs {
		if e.key>>63 == 1 {
			n += int(e.len)
		}
	}
	return n
}

// entry binary-searches the run table.
func (r *Ring) entry(key uint64) (runEntry, bool) {
	i := sort.Search(len(r.runs), func(i int) bool { return r.runs[i].key >= key })
	if i >= len(r.runs) || r.runs[i].key != key {
		return runEntry{}, false
	}
	return r.runs[i], true
}

// cursor binary-searches the run table and views the run's slice, holding a
// pin for as long as the view is alive.
func (r *Ring) cursor(key uint64) Cursor {
	e, found := r.entry(key)
	if !found || e.len == 0 {
		return NewSliceCursor(nil)
	}
	if !r.a.Pin() {
		// The arena is gone: the caller kept the Ring past its last
		// reference. Report it rather than handing back a view into
		// unmapped memory.
		return NewErrCursor(fmt.Errorf("index: ring: snapshot has been released"))
	}
	return &ringCursor{
		SliceCursor: *NewSliceCursor(r.a.Uint64s(r.base+e.off*8, int(e.len))),
		a:           r.a,
	}
}

// ringCursor is a SliceCursor over arena memory that releases its pin when
// closed. Without the pin the mapping could be torn down mid-iteration by a
// concurrent snapshot rebuild.
type ringCursor struct {
	SliceCursor
	a      *arena.Arena
	closed bool
}

func (c *ringCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.a.Unpin()
}

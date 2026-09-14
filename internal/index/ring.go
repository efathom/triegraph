package index

import (
	"cmp"
	"fmt"
	"slices"
	"sort"
	"sync"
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
	// outEdges is OutEdges' answer, computed once: the Ring is immutable
	// and the count is a pass over every run, which a caller that opens a
	// sampler per hop was paying on each open.
	outEdges     int
	outEdgesOnce sync.Once
	// outEtypes is OutEtypes' answer, computed once for the same reason.
	outEtypes     []uint16
	outEtypesOnce sync.Once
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
//
// Edges are held as one flat array of (run key, value) pairs rather than
// as a map of runs to slices. The map form cost a map entry, a slice
// header and append slack for every run, plus intermediate key and value
// slices at Build, all live while the arena was being mapped: a scale-10
// rebuild of 158M edges allocated 18.8 GiB of Go heap for a snapshot
// about a fifth that size. The flat form is 16 bytes per direction per
// edge and nothing per run until Build walks the sorted array.
//
// The cost is one sort of the whole array instead of many small ones.
// That is the right trade here: it is modest work next to the
// full-keyspace scan that feeds the builder, which dominates a rebuild.
type RingBuilder struct {
	ents []ringEntry
	n    int
	max  uint64 // largest vid seen, checked against MaxRingVID at Build
}

// ringEntry is one direction of one edge: which run it belongs to, and
// the vertex on the other end.
type ringEntry struct {
	key uint64
	val uint64
}

// Grow reserves room for n edges. It is a hint and nothing more -- a
// wrong hint, or none, produces exactly the same snapshot -- but without
// it append doubling leaves up to half the array as slack, which at 158M
// edges is gigabytes.
func (b *RingBuilder) Grow(n int) {
	if n <= 0 {
		return
	}
	if want := 2 * n; cap(b.ents)-len(b.ents) < want {
		next := make([]ringEntry, len(b.ents), len(b.ents)+want)
		copy(next, b.ents)
		b.ents = next
	}
}

func (b *RingBuilder) Add(src uint64, etype uint16, dst uint64) {
	if src > b.max {
		b.max = src
	}
	if dst > b.max {
		b.max = dst
	}
	b.ents = append(b.ents,
		ringEntry{key: runKey(true, etype, src), val: dst},
		ringEntry{key: runKey(false, etype, dst), val: src})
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

	// Sorting by key then value puts every run contiguous and each run's
	// values ascending, so the dedup below is a linear scan and the runs
	// come out in the order the cursor lookup expects.
	slices.SortFunc(b.ents, func(x, y ringEntry) int {
		if x.key != y.key {
			return cmp.Compare(x.key, y.key)
		}
		return cmp.Compare(x.val, y.val)
	})

	// Compact in place: drop duplicates and count the runs. Writing back
	// over the same array is what keeps this from needing a second copy of
	// the whole snapshot at the moment the arena is also being mapped.
	total, runCount := 0, 0
	for _, e := range b.ents {
		if total > 0 {
			prev := b.ents[total-1]
			if prev.key == e.key && prev.val == e.val {
				continue // the same edge added twice
			}
			if prev.key != e.key {
				runCount++
			}
		} else {
			runCount++
		}
		b.ents[total] = e
		total++
	}
	ents := b.ents[:total]

	// An empty builder seals nothing: arena.New substitutes a 64 MiB default
	// for a zero size, so without this early return every empty snapshot
	// would hold a 64 MiB mapping behind zero runs.
	if total == 0 {
		return &Ring{edges: b.n}, nil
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

	runs := make([]runEntry, 0, runCount)
	for i, e := range ents {
		view[i] = e.val
		if i == 0 || ents[i-1].key != e.key {
			runs = append(runs, runEntry{key: e.key, off: uint32(i), len: 1})
			continue
		}
		runs[len(runs)-1].len++
	}
	a.Seal()

	// The entries are dead now and are the largest thing this function
	// holds; dropping the reference lets the next GC reclaim them rather
	// than keeping them alive for as long as the builder is in scope.
	b.ents = nil

	return &Ring{a: a, runs: runs, base: off, edges: b.n}, nil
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
//
// Computed once and shared: the Ring is immutable, and a sampler opened
// per hop must not pay a pass over every run each time. Callers must not
// modify the result.
func (r *Ring) OutEtypes() []uint16 {
	r.outEtypesOnce.Do(func() {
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
		r.outEtypes = out
	})
	return r.outEtypes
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

// EmptyRunView is a view of no keys, holding no pin: what a source answers
// for a vertex it can prove has no out-edges, so the caller need not
// fall back to a store cursor to learn the same thing.
func EmptyRunView() *RunView { return &RunView{} }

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
	r.outEdgesOnce.Do(func() {
		for _, e := range r.runs {
			if e.key>>63 == 1 {
				r.outEdges += int(e.len)
			}
		}
	})
	return r.outEdges
}

// entry binary-searches the run table. Written out rather than through
// sort.Search: the closure call per probe was a third of a sampling hop
// that probes every edge type of every frontier vertex.
func (r *Ring) entry(key uint64) (runEntry, bool) {
	runs := r.runs
	lo, hi := 0, len(runs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if runs[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(runs) || runs[lo].key != key {
		return runEntry{}, false
	}
	return runs[lo], true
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

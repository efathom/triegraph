package server

import (
	"fmt"
	"math/rand/v2"
	"sync"

	"triegraph/internal/analytics"
	"triegraph/internal/arena"
	"triegraph/internal/exec"
	"triegraph/internal/index"
)

// materializeSegment is the arena segment size for materialized runs. A
// pooled arena is required, not a single one: Ring.Build seals what it
// writes and a sealed arena rejects every later Alloc, so one arena could
// serve only one materialization.
const materializeSegment = 8 << 20

var _ analytics.NeighborSampler = (*RingSampler)(nil)

// RingSampler is the storage-backed analytics.NeighborSampler. It answers a
// vertex by one of three paths, in order:
//
//  1. Zero-copy snapshot view, when the source is a SamplingCursorSource
//     that can answer with one contiguous deduplicated run. No copy, no
//     allocation. This is the path typed PPR takes.
//  2. Materialized run: drain the tiered cursor once into a sampler-owned
//     arena pool, memoized for the sampler's life.
//  3. Failure: recorded on a sticky first-error-wins field, reachable
//     through Err.
//
// Path 1 fires only for single-edge-type adjacency, so a whole-graph PPR
// over a vertex with several edge types materializes. That amortizes better
// than it looks: walks concentrate on high in-degree vertices, so the hubs
// that cost most to materialize are the ones drawn from most often.
//
// PIN LIFETIME. Every path-1 run holds one arena pin for as long as it is
// memoized, so a run pins the snapshot arena for its whole walk phase. That
// is safe by construction -- RebuildSnapshot may swap the snapshot, and the
// old mapping survives until its last pin drops. One pin keeps the old
// mapping alive exactly as long as a thousand do, so the cap does not bound
// that; what it bounds is the per-run bookkeeping (a RunView, a sampleRun
// and a map entry, ~200 bytes). maxPinnedRuns caps how many are held and
// eviction drops the least recently USED run (every lookup, hit or miss,
// moves the run to the front of the LRU list). The default is sized so a
// walk phase's working set fits: at 1024, FORA on a 335k-vertex graph
// re-opened runs 32M times and ran slower than the cold path; at 65536 it
// re-opened 20k times and ran faster. Least-recently-OPENED would be the wrong policy here:
// a walk phase concentrates on the same hub set for its whole life, so
// evicting by open order evicts the hottest hubs first and re-opens them
// immediately. Close releases all of them plus the pool, and is mandatory:
// callers defer it, including on error paths.
//
// CONCURRENCY. Every method except Close may be called from several
// goroutines. OutDegree and SampleOut read the run under s.mu; OutNeighbors
// cannot (its yield callback re-enters the sampler, so holding the lock
// across it would deadlock) and instead marks the run in use for the
// duration of the enumeration, which makes eviction skip it. Those two
// mechanisms cover a run already handed to a caller; a run getLocked has
// just opened is covered by the third, evictExcluding, because it is
// pinned and in the map before anyone can have marked it. Close is the
// exception -- it releases every pin unconditionally -- so it must not run
// concurrently with any other call. FORA drives one sampler from one
// goroutine, which satisfies that trivially.
//
// STALENESS. A sampler captures the snapshot, delta and dirty set that
// existed when it was opened, and memoizes each run on first touch for its
// whole life. A sampler held across writes therefore serves increasingly
// stale adjacency: neither a later RebuildSnapshot nor a newly dirtied
// vertex is visible to it. That is exactly what an analytics run wants (a
// consistent graph for the whole computation), but it means a long-lived
// sampler is not a general read path. Open one per computation.
type RingSampler struct {
	src      exec.CursorSource
	sampling exec.SamplingCursorSource // nil when src has no fast path
	etypes   []uint16                  // the types src is configured for; see Run
	maxPins  int

	mu   sync.Mutex
	runs map[uint64]*sampleRun
	// lru is every run holding a live snapshot pin, most recently used
	// first, as an intrusive doubly-linked list through sampleRun; npinned
	// is its length. A lookup moves its run to the front and eviction
	// takes from the back, both O(1). It used to be an unordered slice
	// with a use stamp per run, scanned in full for the oldest on every
	// open past the cap: ~1024 map lookups per first touch at the default
	// cap, which made FORA's warm path slower than its cold one.
	lru      sampleRun // sentinel: lru.next is the newest, lru.prev the oldest
	npinned  int
	pool     *arena.Pool
	pinnedAr map[*arena.Arena]bool // materialization segments we hold pins on
	fastHits uint64
	matRuns  uint64
	matBytes int
	closers  []func()
	edgeSrc  string
	err      error
	closed   bool

	// walks is the pre-sampled walk table for this sampler's snapshot and
	// edge type, or nil. drifted reports whether anything in the partition
	// has been written since that snapshot; see SampleWalk for why one dirty
	// vertex anywhere retires the whole table.
	walks    *index.WalkTable
	drifted  bool
	walkHits uint64
	walkMiss uint64

	// evictions and evictExamined count evicted runs and the candidates
	// looked at to find them; evictStats reports them to tests, which pin
	// that eviction is O(1) per run.
	evictions     uint64
	evictExamined uint64
}

var _ analytics.WalkSampler = (*RingSampler)(nil)

// setWalkTable binds a pre-sampled walk table to this sampler. drifted is the
// snapshot's own verdict on whether it still describes the partition,
// captured at the same moment as the table so the two cannot disagree.
func (s *RingSampler) setWalkTable(t *index.WalkTable, drifted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.walks = t
	s.drifted = drifted
}

// SampleWalk answers one alpha-terminated walk from the pre-sampled table.
//
// ok is false on a miss, and a miss draws NOTHING from rng: FORA's live walk
// is bit-reproducible from its seed, so a miss that drew first would shift
// every subsequent walk on a graph that merely lacked a cache.
//
// A miss is returned for four reasons, none of them distinguished, because
// the caller's response to all four is the same -- walk live:
//
//   - No table: none built yet, a build still running, or a build that failed.
//   - An alpha the table was not sampled at. A table sampled at a different
//     termination probability estimates a different quantity and nothing
//     downstream could tell.
//   - No entry for v, which is what a dangling vertex gets.
//   - The partition has drifted: ANY vertex has been written since the
//     snapshot the table was sampled from.
//
// That last rule is deliberately blunt, and it is the conservative choice
// rather than an oversight. A walk traverses far beyond its start vertex, so
// a single mutated vertex anywhere can invalidate walks that never started
// near it, and deciding WHICH entries a given write invalidated is drift
// accounting -- an M5 design this milestone explicitly does not pre-empt.
// Until it exists, a written-to partition degrades all the way to live
// walking: slower, never wrong.
func (s *RingSampler) SampleWalk(v uint64, alpha float64, rng *rand.Rand) (uint64, bool) {
	s.mu.Lock()
	tbl, drifted := s.walks, s.drifted
	if tbl == nil || drifted || tbl.Alpha() != alpha {
		s.walkMiss++
		s.mu.Unlock()
		return 0, false
	}
	s.mu.Unlock()

	view, ok := tbl.Walks(v)
	if !ok {
		s.mu.Lock()
		s.walkMiss++
		s.mu.Unlock()
		return 0, false
	}
	defer view.Release()

	// The draw happens only after the hit, so a miss leaves rng untouched.
	end := view.At(rng.IntN(view.Len()))
	s.mu.Lock()
	s.walkHits++
	s.mu.Unlock()
	return end, true
}

// WalkTableHits and WalkTableMisses count walks served from the table and
// walks sent to the live path.
//
// They exist so a test can prove the FALLBACK ran, not merely that it was
// available: a miss path that no test ever executes is the shape of bug M3-4's
// reviews found twice. Same reason FastPathHits exists, and the same caveat --
// these are counts of work absorbed and deflected, not a hit rate.
func (s *RingSampler) WalkTableHits() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.walkHits
}

func (s *RingSampler) WalkTableMisses() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.walkMiss
}

// sampleRun is one vertex's drawable out-adjacency: either a pinned
// zero-copy view of a snapshot run, or a materialized copy in the pool.
type sampleRun struct {
	view *index.RunView // path 1
	keys []uint64       // path 2
	// vid, prev and next place a path-1 run on the sampler's LRU list;
	// prev and next are nil for a run not on it (path 2, empty).
	vid        uint64
	prev, next *sampleRun
	// inUse is how many enumerations are currently reading this run.
	// Eviction skips a run with inUse > 0, which is what keeps
	// OutNeighbors from reading through a view that a re-entrant open
	// released mid-iteration.
	inUse int
}

func (r *sampleRun) len() int {
	if r.view != nil {
		return r.view.Len()
	}
	return len(r.keys)
}

func (r *sampleRun) at(i int) uint64 {
	if r.view != nil {
		return r.view.At(i)
	}
	return r.keys[i]
}

// DefaultMaxPinnedRuns is NewRingSampler's pin cap when it is given none:
// ~13 MB of bookkeeping at worst. See PIN LIFETIME on RingSampler.
const DefaultMaxPinnedRuns = 1 << 16

// NewRingSampler builds a sampler over src. maxPinnedRuns bounds how many
// snapshot pins are held concurrently; <= 0 means DefaultMaxPinnedRuns.
func NewRingSampler(src exec.CursorSource, maxPinnedRuns int) *RingSampler {
	if maxPinnedRuns <= 0 {
		maxPinnedRuns = DefaultMaxPinnedRuns
	}
	s := &RingSampler{
		src:      src,
		maxPins:  maxPinnedRuns,
		runs:     map[uint64]*sampleRun{},
		pinnedAr: map[*arena.Arena]bool{},
	}
	s.lru.next, s.lru.prev = &s.lru, &s.lru
	if sc, ok := src.(exec.SamplingCursorSource); ok {
		s.sampling = sc
	}
	return s
}

func (s *RingSampler) OutDegree(v uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.getLocked(v)
	if r == nil {
		return 0
	}
	return r.len()
}

// OutNeighbors enumerates in ascending order, matching the sorted run
// SampleOut draws from, so an index means the same vertex in both.
//
// The run is marked in use for the whole enumeration. It has to be: yield
// re-enters the sampler (FORA's push callback asks for each neighbour's
// out-degree, which can open a fresh run and trip eviction), and without
// the mark the run being iterated is a normal eviction candidate -- so its
// view gets Released() and the remaining r.at(i) calls read a mapping
// nothing pins any more, which index.RunView explicitly forbids. Holding
// s.mu across yield instead would deadlock on that same re-entrancy.
// The release is deferred so an early `return false` from yield still
// unmarks the run.
func (s *RingSampler) OutNeighbors(v uint64, yield func(w uint64) bool) {
	r := s.acquire(v)
	if r == nil {
		return
	}
	defer s.releaseRun(r)
	for i := 0; i < r.len(); i++ {
		if !yield(r.at(i)) {
			return
		}
	}
}

// Run hands v's out-adjacency to fn for the duration of the call and
// keeps nothing: n edges, at(i) the i'th as (neighbour, edge type), grouped
// by type in ascending type order and ascending neighbour within a type.
// An edge of each type is its own edge here, the way the graph holds
// them -- not the deduplicated union the cursor paths answer, which a
// neighbour sampler would draw wrongly from (a neighbour reachable by two
// types is two edges). Not called for a vertex with no edges.
//
// Nothing is memoised. A sampling hop touches each frontier vertex once
// and draws from it a handful of times, so memoising the run would only
// churn the LRU -- at 25k frontier vertices against a 4k cap, every open
// past the cap paid an O(cap) eviction scan, which was most of a hop's
// time. The snapshot path pins each type's view for the call only. A
// vertex the snapshot cannot answer alone (dirty, in the delta, or no
// snapshot) is read type by type through the typed cursor source, which
// keeps the merge two-deep instead of one Merge2 per type: that chain is
// what made an every-type hop three hundred times slower than a typed one.
//
// fn must not call back into the sampler.
func (s *RingSampler) Run(v uint64, fn func(n int, at func(i int) (uint64, uint16))) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	if multi, ok := s.src.(exec.MultiRunSource); ok {
		if runs, ok := multi.OutRuns(v, s.etypes); ok {
			runWithViews(runs, fn)
			return
		}
	}
	typed, ok := s.src.(exec.TypedCursorSource)
	if !ok {
		return
	}
	var dsts []uint64
	var ets []uint16
	for _, et := range s.etypes {
		c := typed.OutTyped(v, []uint16{et})
		for ; !c.AtEnd(); c.Next() {
			dsts = append(dsts, c.Key())
			ets = append(ets, et)
		}
		err := c.Err()
		c.Close()
		if err != nil {
			s.mu.Lock()
			if s.err == nil {
				s.err = fmt.Errorf("analytics: sampler: vertex %d: %w", v, err)
			}
			s.mu.Unlock()
			return
		}
	}
	if len(dsts) > 0 {
		fn(len(dsts), func(i int) (uint64, uint16) { return dsts[i], ets[i] })
	}
}

// runWithViews presents several typed views as one indexable run and
// releases them after.
func runWithViews(runs []exec.TypedRunView, fn func(n int, at func(i int) (uint64, uint16))) {
	defer func() {
		for _, r := range runs {
			r.View.Release()
		}
	}()
	n := 0
	for _, r := range runs {
		n += r.View.Len()
	}
	if n == 0 {
		return
	}
	if len(runs) == 1 {
		v, et := runs[0].View, runs[0].EType
		fn(n, func(i int) (uint64, uint16) { return v.At(i), et })
		return
	}
	// starts[k] is the first index of run k; a draw walks the few runs.
	starts := make([]int, len(runs))
	for k := 1; k < len(runs); k++ {
		starts[k] = starts[k-1] + runs[k-1].View.Len()
	}
	fn(n, func(i int) (uint64, uint16) {
		k := len(runs) - 1
		for k > 0 && starts[k] > i {
			k--
		}
		return runs[k].View.At(i - starts[k]), runs[k].EType
	})
}

func (s *RingSampler) SampleOut(v uint64, rng *rand.Rand) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.getLocked(v)
	if r == nil || r.len() == 0 {
		return 0, false
	}
	// Read under the lock: rng.IntN cannot re-enter the sampler, so unlike
	// OutNeighbors there is no reason to expose the run to eviction here.
	return r.at(rng.IntN(r.len())), true
}

func (s *RingSampler) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// FastPathHits counts zero-copy path-1 OPENS, not a hit rate: there is no
// miss denominator in it, and a vertex re-opened after eviction is counted
// again every time. So it can exceed the number of distinct vertices
// touched (and does, at a small maxPinnedRuns), and it is a measure of how
// much work the fast path absorbed rather than of what fraction of lookups
// took it. Tests use it as proof the path ran at all; operators use it
// against MaterializedRuns to see whether typed PPR is worth routing for.
func (s *RingSampler) FastPathHits() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fastHits
}

// PinnedRuns is how many path-1 runs currently hold a snapshot pin, bounded
// by maxPinnedRuns except while an in-use run blocks its own eviction.
func (s *RingSampler) PinnedRuns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.npinned
}

// MaterializedRuns counts successful path-2 allocations: vertices drained
// through the cursor and copied into the pool because no zero-copy snapshot
// view was available. It is the materialization path's analogue of
// FastPathHits, needed anywhere a test or metric must show that path was
// actually exercised rather than merely available.
func (s *RingSampler) MaterializedRuns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int(s.matRuns)
}

// MaterializedBytes reports the bytes copied into the materialization pool
// across the sampler's life. Total materialization is sum-of-degrees over
// touched vertices, unbounded in the worst case, so this is what sizes
// maxPinnedRuns and the arena segment against a real workload rather than
// a guess.
func (s *RingSampler) MaterializedBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.matBytes
}

// AddCloser registers a cleanup to run at Close, so a caller that built the
// underlying cursor source can tie its lifetime to the sampler's instead of
// handing the caller a second thing to remember to close.
func (s *RingSampler) AddCloser(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closers = append(s.closers, f)
}

// setEdgeCountSource records where OpenSampler's m came from, at the same
// moment OpenSampler decided it under one snapMu read. Stashing it here
// instead of leaving the caller to re-derive it (e.g. by re-checking
// whether a snapshot is loaded) closes the window where a RebuildSnapshot
// could swap in a snapshot between OpenSampler returning and the caller
// checking, which would report the fallback raw count as deduplicated.
func (s *RingSampler) setEdgeCountSource(src string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.edgeSrc = src
}

// EdgeCountSource reports where the edge count passed to FORA as m came
// from. For a sampler built by OpenSampler that is one of "snapshot
// (deduplicated)" (a whole-graph run with a snapshot loaded), "raw
// per-type counters (not deduplicated)" (a whole-graph run without one) or
// "raw per-type counters for the requested types (not deduplicated)" (an
// explicit edge-type subset, which the snapshot's whole-graph OutEdges
// cannot answer). It is "" for a sampler built directly via
// NewRingSampler.
func (s *RingSampler) EdgeCountSource() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.edgeSrc
}

// Close releases every pin and the pool. Idempotent.
func (s *RingSampler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for _, r := range s.runs {
		if r.view != nil {
			r.view.Release()
		}
	}
	s.runs = map[uint64]*sampleRun{}
	s.lru.next, s.lru.prev = &s.lru, &s.lru
	s.npinned = 0
	for a := range s.pinnedAr {
		a.Unpin()
	}
	s.pinnedAr = map[*arena.Arena]bool{}
	if s.pool != nil {
		_ = s.pool.Close()
		s.pool = nil
	}
	for _, f := range s.closers {
		f()
	}
	s.closers = nil
}

// getLocked returns v's memoized run, opening it on first touch, and
// refreshes its use stamp so eviction sees a genuine LRU order. It returns
// nil when the run could not be opened; the reason is on s.err if it was a
// failure rather than a genuinely empty adjacency. s.mu must be held.
func (s *RingSampler) getLocked(v uint64) *sampleRun {
	if s.closed {
		return nil
	}
	if r, ok := s.runs[v]; ok {
		if r.next != nil {
			s.lruUnlink(r)
			s.lruPushFront(r)
		}
		return r
	}
	if s.sampling != nil {
		if view, ok := s.sampling.OutRun(v); ok {
			if view.Len() == 0 {
				// Proven empty by the snapshot: memoise as an empty run
				// that holds no pin, the way a materialised empty run
				// would, so it never counts against the pin cap.
				view.Release()
				r := &sampleRun{}
				s.runs[v] = r
				return r
			}
			r := &sampleRun{view: view, vid: v}
			s.runs[v] = r
			s.lruPushFront(r)
			s.fastHits++
			// Excluded from its own eviction: the run is pinned and in the
			// map but not yet in use, so at a small cap with every other
			// pinned run in use it would be the only candidate and would
			// release the view this call is about to return. See
			// evictExcluding.
			s.evictExcluding(v)
			return r
		}
	}
	keys, err := s.materializeLocked(v)
	if err != nil {
		if s.err == nil {
			s.err = fmt.Errorf("analytics: sampler: vertex %d: %w", v, err)
		}
		return nil
	}
	r := &sampleRun{keys: keys}
	s.runs[v] = r
	return r
}

// acquire is getLocked plus a claim on the run, for a caller that must read
// it after dropping s.mu. Every acquire is paired with a releaseRun.
func (s *RingSampler) acquire(v uint64) *sampleRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.getLocked(v)
	if r != nil {
		r.inUse++
	}
	return r
}

// releaseRun drops a claim taken by acquire and re-runs eviction: the run
// just freed may be the one that was over the cap all along, and eviction
// skipped it while it was in use.
func (s *RingSampler) releaseRun(r *sampleRun) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.inUse > 0 {
		r.inUse--
	}
	s.evictLocked()
}

// materializeLocked drains v's cursor once into the pool. The cursor
// collapses duplicate keys per the Cursor contract, so what lands is
// already the deduplicated set -- the same set OutDegree and the push phase
// see.
func (s *RingSampler) materializeLocked(v uint64) ([]uint64, error) {
	c := s.src.Out(v)
	defer c.Close()
	var tmp []uint64
	for ; !c.AtEnd(); c.Next() {
		tmp = append(tmp, c.Key())
	}
	// An exhausted cursor and a failed one look identical from AtEnd, so
	// this check is what stops a storage error from reading back as "this
	// vertex has no neighbours" -- which FORA would turn into a teleport.
	if err := c.Err(); err != nil {
		return nil, err
	}
	if len(tmp) == 0 {
		return nil, nil
	}
	if s.pool == nil {
		s.pool = arena.NewPool("fora-sampler", materializeSegment)
	}
	a, off, err := s.pool.Alloc(len(tmp) * 8)
	if err != nil {
		return nil, err
	}
	if !s.pinnedAr[a] {
		if !a.Pin() {
			return nil, fmt.Errorf("analytics: sampler: cannot pin materialization segment")
		}
		s.pinnedAr[a] = true
	}
	view := a.Uint64s(off, len(tmp))
	copy(view, tmp)
	// Only now has the run actually been materialized: allocated, pinned,
	// and copied. Counting earlier (e.g. right after Alloc) would count a
	// run whose Pin() then failed, even though no data was ever copied.
	s.matRuns++
	s.matBytes += len(tmp) * 8
	return view, nil
}

// evictLocked drops least-recently-used pinned views back to the cap, with
// every pinned run a candidate. s.mu must be held.
func (s *RingSampler) evictLocked() { s.evict(0, false) }

// evictExcluding is evictLocked with one vertex held out of the candidate
// set: the run getLocked has just opened and has not yet handed back to
// its caller. s.mu must be held.
//
// That run needs holding out because it is not protected by anything else.
// It is already in s.runs and on s.lru, so it is a normal LRU candidate,
// but inUse is still 0 -- acquire only marks it AFTER getLocked returns,
// and OutDegree/SampleOut never mark it at all. So at a cap where every
// other pinned run is in use it is the ONLY candidate, and eviction
// Release()s its view and deletes its map entry before the caller has read
// a single key from it. OutNeighbors then iterates, and OutDegree and
// SampleOut read r.len()/r.at(), through a view whose pin is gone -- which
// index.RunView explicitly forbids.
//
// The exclusion composes with the in-use skip rather than replacing it:
// in-use covers a run already handed out, this covers the one still in
// flight.
func (s *RingSampler) evictExcluding(v uint64) { s.evict(v, true) }

// evict drops least-recently-used pinned views back to the cap, skipping
// the excluded vid when hasExclude. Only path-1 runs are evicted;
// materialized runs live in the pool until Close, where they cost memory
// but hold no snapshot pin. s.mu must be held; call it through evictLocked
// or evictExcluding rather than directly.
//
// A run that some enumeration is currently reading (inUse > 0) is skipped,
// never released -- that is the whole guard against OutNeighbors reading
// through a torn-down view -- and so is the excluded vid, if any. When
// every pinned run is in use or excluded the loop evicts NOTHING and
// returns: exceeding the cap by the handful of runs a call stack can hold
// at once is a bounded memory overshoot, whereas spinning or blocking here
// would hang the push phase that is holding them.
func (s *RingSampler) evict(exclude uint64, hasExclude bool) {
	// Walk from the oldest end. A run skipped here (in use, or excluded) is
	// one a live call stack is holding, so the walk passes at most a
	// handful of them per eviction, and a pass that reaches the sentinel
	// has found nothing evictable and stops.
	r := s.lru.prev
	for s.npinned > s.maxPins && r != &s.lru {
		s.evictExamined++
		prev := r.prev
		if r.inUse > 0 || (hasExclude && r.vid == exclude) {
			r = prev
			continue
		}
		s.evictions++
		s.lruUnlink(r)
		r.view.Release()
		delete(s.runs, r.vid)
		r = prev
	}
}

func (s *RingSampler) lruPushFront(r *sampleRun) {
	r.prev, r.next = &s.lru, s.lru.next
	s.lru.next.prev = r
	s.lru.next = r
	s.npinned++
}

func (s *RingSampler) lruUnlink(r *sampleRun) {
	r.prev.next, r.next.prev = r.next, r.prev
	r.prev, r.next = nil, nil
	s.npinned--
}

// evictStats reports how many runs eviction has dropped and how many
// candidates it examined to find them.
func (s *RingSampler) evictStats() (evictions, examined uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.evictions, s.evictExamined
}

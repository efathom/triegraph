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
// old mapping survives until its last pin drops -- but it is a real memory
// commitment, so maxPinnedRuns bounds how many are held and eviction is
// least-recently-used. Close releases all of them plus the pool, and is
// mandatory: callers defer it, including on error paths.
type RingSampler struct {
	src      exec.CursorSource
	sampling exec.SamplingCursorSource // nil when src has no fast path
	maxPins  int

	mu       sync.Mutex
	runs     map[uint64]*sampleRun
	lru      []uint64 // vids with a live pin, oldest first
	pool     *arena.Pool
	pinnedAr map[*arena.Arena]bool // materialization segments we hold pins on
	fastHits uint64
	matRuns  uint64
	matBytes int
	closers  []func()
	edgeSrc  string
	err      error
	closed   bool
}

// sampleRun is one vertex's drawable out-adjacency: either a pinned
// zero-copy view of a snapshot run, or a materialized copy in the pool.
type sampleRun struct {
	view *index.RunView // path 1
	keys []uint64       // path 2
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

// NewRingSampler builds a sampler over src. maxPinnedRuns bounds how many
// snapshot pins are held concurrently; <= 0 means a default of 1024.
func NewRingSampler(src exec.CursorSource, maxPinnedRuns int) *RingSampler {
	if maxPinnedRuns <= 0 {
		maxPinnedRuns = 1024
	}
	s := &RingSampler{
		src:      src,
		maxPins:  maxPinnedRuns,
		runs:     map[uint64]*sampleRun{},
		pinnedAr: map[*arena.Arena]bool{},
	}
	if sc, ok := src.(exec.SamplingCursorSource); ok {
		s.sampling = sc
	}
	return s
}

func (s *RingSampler) OutDegree(v uint64) int {
	r := s.get(v)
	if r == nil {
		return 0
	}
	return r.len()
}

// OutNeighbors enumerates in ascending order, matching the sorted run
// SampleOut draws from, so an index means the same vertex in both.
func (s *RingSampler) OutNeighbors(v uint64, yield func(w uint64) bool) {
	r := s.get(v)
	if r == nil {
		return
	}
	for i := 0; i < r.len(); i++ {
		if !yield(r.at(i)) {
			return
		}
	}
}

func (s *RingSampler) SampleOut(v uint64, rng *rand.Rand) (uint64, bool) {
	r := s.get(v)
	if r == nil || r.len() == 0 {
		return 0, false
	}
	return r.at(rng.IntN(r.len())), true
}

func (s *RingSampler) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// FastPathHits and PinnedRuns are for tests and metrics: the hit rate is
// what tells an operator whether typed PPR is worth routing for.
func (s *RingSampler) FastPathHits() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fastHits
}

func (s *RingSampler) PinnedRuns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.lru)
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
// from -- "snapshot (deduplicated)" or "raw per-type counters (not
// deduplicated)" for a sampler built by OpenSampler, or "" for a sampler
// built directly via NewRingSampler.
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
	s.lru = nil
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

// get returns v's memoized run, opening it on first touch. It returns nil
// when the run could not be opened; the reason is on s.err if it was a
// failure rather than a genuinely empty adjacency.
func (s *RingSampler) get(v uint64) *sampleRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if r, ok := s.runs[v]; ok {
		return r
	}
	if s.sampling != nil {
		if view, ok := s.sampling.OutRun(v); ok {
			r := &sampleRun{view: view}
			s.runs[v] = r
			s.lru = append(s.lru, v)
			s.fastHits++
			s.evictLocked()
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

// evictLocked drops least-recently-opened pinned views back to the cap.
// Only path-1 runs are evicted; materialized runs live in the pool until
// Close, where they cost memory but hold no snapshot pin.
func (s *RingSampler) evictLocked() {
	for len(s.lru) > s.maxPins {
		v := s.lru[0]
		s.lru = s.lru[1:]
		if r, ok := s.runs[v]; ok {
			if r.view != nil {
				r.view.Release()
			}
			delete(s.runs, v)
		}
	}
}

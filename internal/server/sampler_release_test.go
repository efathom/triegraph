package server

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"triegraph/internal/analytics"
	"triegraph/internal/exec"
	"triegraph/internal/index"
)

// viewTracker wraps a SamplingCursorSource and remembers the most recent
// RunView handed out for each vertex, so a test can ask -- from outside the
// sampler -- whether the view a read went through is still pinned.
//
// Remembering only the latest view per vid is sufficient and cannot produce
// a false alarm: a vertex re-opened mid-iteration replaces the entry with a
// FRESH (unreleased) view, so the worst a stale entry can do is under-count
// violations.
type viewTracker struct {
	inner exec.SamplingCursorSource
	views map[uint64]*index.RunView
}

func newViewTracker(inner exec.SamplingCursorSource) *viewTracker {
	return &viewTracker{inner: inner, views: map[uint64]*index.RunView{}}
}

func (t *viewTracker) Out(vid uint64) index.Cursor { return t.inner.Out(vid) }
func (t *viewTracker) In(vid uint64) index.Cursor  { return t.inner.In(vid) }

func (t *viewTracker) OutRun(vid uint64) (*index.RunView, bool) {
	v, ok := t.inner.OutRun(vid)
	if ok {
		t.views[vid] = v
	}
	return v, ok
}

func (t *viewTracker) OutRunTyped(vid uint64, types []uint16) (*index.RunView, bool) {
	v, ok := t.inner.OutRunTyped(vid, types)
	if ok {
		t.views[vid] = v
	}
	return v, ok
}

// releaseCheckSampler asserts index.RunView's stated contract ("a view must
// not be used after Release") on every neighbour the push phase enumerates.
//
// The check is placed at the TOP of the yield callback, before FORA's own
// callback runs, and that placement is what makes it precise: OutNeighbors
// evaluates r.at(i) and then calls yield(i), so if the view is released on
// entry to yield(i), the value just handed over was read through a released
// view. The release itself happens inside yield(i-1), because FORA's
// callback re-enters the sampler (pushIfActive -> OutDegree -> get -> a
// fresh open -> eviction).
type releaseCheckSampler struct {
	*RingSampler
	tr         *viewTracker
	reads      int
	violations int
}

func (s *releaseCheckSampler) OutNeighbors(v uint64, yield func(w uint64) bool) {
	s.RingSampler.OutNeighbors(v, func(w uint64) bool {
		s.reads++
		if view, ok := s.tr.views[v]; ok && view.Released() {
			s.violations++
		}
		return yield(w)
	})
}

// A run being enumerated must not be evicted out from under the
// enumeration. This is the regression guard for the use-after-Release the
// re-entrant push loop caused: OutNeighbors dropped s.mu before iterating,
// FORA's yield callback re-entered get() for each neighbour, and the fresh
// open evicted -- and Released() -- the very run the loop was still reading
// from.
//
// It runs the real FORA over the same fast-path fixture the equivalence
// test uses, at the same deliberately small maxPins, because the defect
// only appears under eviction pressure.
func TestRingSamplerDoesNotReadThroughReleasedViews(t *testing.T) {
	const n = uint64(20000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(17, 19)), int(n), 3)

	ring := ringFromGraph(t, g, n)
	defer ring.Close()

	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })
	tr := newViewTracker(tiered)

	const maxPins = 8
	sto := NewRingSampler(tr, maxPins)
	defer sto.Close()
	chk := &releaseCheckSampler{RingSampler: sto, tr: tr}

	cfg := analytics.SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5, Delta: 1.0 / float64(n), Pf: 1.0 / float64(n),
		Tuner: analytics.NewTuner(1.0),
	}
	const src = n / 2

	if _, _ = analytics.FORA(chk, src, n, uint64(ring.OutEdges()), cfg,
		rand.New(rand.NewPCG(23, 29))); sto.Err() != nil {
		t.Fatalf("sampler recorded: %v", sto.Err())
	}

	// The assertion is only meaningful if the push phase actually enumerated
	// a lot of neighbours under eviction pressure.
	if chk.reads < 100 {
		t.Fatalf("only %d neighbours enumerated: the fixture stopped exercising the push phase", chk.reads)
	}
	if got := sto.FastPathHits(); got <= maxPins {
		t.Fatalf("FastPathHits = %d, maxPins = %d: eviction never ran, so this test proves nothing",
			got, maxPins)
	}
	if chk.violations != 0 {
		t.Fatalf("%d of %d enumerated neighbours were read through an already-released RunView",
			chk.violations, chk.reads)
	}
	t.Logf("%d neighbours enumerated, 0 read through a released view (fast-path opens = %d, cap = %d)",
		chk.reads, sto.FastPathHits(), maxPins)
}

// The concurrency contract in RingSampler's doc comment, exercised rather
// than merely asserted: several goroutines share one sampler at a pin cap
// far below the working set, so eviction runs constantly, and each
// enumeration re-enters the sampler from inside yield exactly as FORA's
// push callback does while checking its own results.
//
// What this covers and what it does not: under -race it covers the shared
// bookkeeping (the run map, the pinned set, the counters) and it covers
// answer correctness under concurrent eviction. It does NOT detect the
// use-after-Release that motivated the in-use mark -- that one is a
// lifetime bug, not a data race, and the race detector is blind to it
// because the arena stays mapped through the Ring's owner reference. The
// test above is the one that catches it.
func TestRingSamplerIsSafeForConcurrentReaders(t *testing.T) {
	const n = uint64(2000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(5, 7)), int(n), 3)
	ring := ringFromGraph(t, g, n)
	defer ring.Close()

	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })
	s := NewRingSampler(tiered, 4)
	defer s.Close()

	// The expected answers, computed once up front so the goroutines only
	// read shared state.
	want := map[uint64][]uint64{}
	for v := uint64(0); v < n; v++ {
		g.OutNeighbors(v, func(w uint64) bool { want[v] = append(want[v], w); return true })
	}

	const goroutines = 8
	errs := make(chan error, goroutines)
	var wg sync.WaitGroup
	for gi := 0; gi < goroutines; gi++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, 11))
			for i := 0; i < 400; i++ {
				v := uint64(rng.IntN(int(n)))
				var got []uint64
				s.OutNeighbors(v, func(w uint64) bool {
					// Re-enter the sampler from inside yield, exactly as
					// FORA's push callback does.
					s.OutDegree(w)
					got = append(got, w)
					return true
				})
				if len(got) != len(want[v]) {
					errs <- fmt.Errorf("vertex %d: enumerated %d neighbours, want %d", v, len(got), len(want[v]))
					return
				}
				for j := range got {
					if got[j] != want[v][j] {
						errs <- fmt.Errorf("vertex %d index %d: got %d, want %d", v, j, got[j], want[v][j])
						return
					}
				}
				if d := s.OutDegree(v); d != len(want[v]) {
					errs <- fmt.Errorf("vertex %d: OutDegree %d, want %d", v, d, len(want[v]))
					return
				}
				if w, ok := s.SampleOut(v, rng); ok && !slices.Contains(want[v], w) {
					errs <- fmt.Errorf("vertex %d: SampleOut drew %d, not a neighbour", v, w)
					return
				}
			}
		}(uint64(gi))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if err := s.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}
}

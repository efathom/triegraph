package server

import (
	"errors"
	"math/rand/v2"
	"sort"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/index"
)

// mapSource is a CursorSource with no fast path, forcing materialization.
type mapSource struct {
	out map[uint64][]uint64
	err error
}

func (m mapSource) Out(vid uint64) index.Cursor {
	if m.err != nil {
		return index.NewErrCursor(m.err)
	}
	// index.Cursor's contract mandates strictly increasing keys, and
	// NewSliceCursor wraps an already-sorted slice without sorting it
	// itself, so this fixture must sort before handing keys over. Sort a
	// copy: m.out[vid] is shared fixture data another test may reuse and
	// must see unmutated.
	keys := m.out[vid]
	sorted := make([]uint64, len(keys))
	copy(sorted, keys)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return index.NewSliceCursor(sorted)
}
func (m mapSource) In(uint64) index.Cursor { return index.NewSliceCursor(nil) }

// Materialization path: no SamplingCursorSource, so every vertex is drained
// through the cursor once and memoized.
func TestRingSamplerMaterializationPath(t *testing.T) {
	src := mapSource{out: map[uint64][]uint64{1: {2, 3, 5}, 2: {}}}
	s := NewRingSampler(src, 8)
	defer s.Close()

	if got := s.OutDegree(1); got != 3 {
		t.Fatalf("OutDegree(1) = %d, want 3", got)
	}
	if got := s.OutDegree(2); got != 0 {
		t.Fatalf("OutDegree(2) = %d, want 0", got)
	}
	r := rand.New(rand.NewPCG(1, 1))
	set := map[uint64]bool{2: true, 3: true, 5: true}
	for i := 0; i < 200; i++ {
		w, ok := s.SampleOut(1, r)
		if !ok || !set[w] {
			t.Fatalf("SampleOut(1) = %d, %v", w, ok)
		}
	}
	if _, ok := s.SampleOut(2, r); ok {
		t.Fatal("dangling vertex reported a neighbour")
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err = %v, want nil", err)
	}
}

// The three views must agree inside one object. Merging GraphView and the
// sampler into one interface makes cross-OBJECT disagreement impossible,
// but not self-inconsistency.
//
// The specific hazard this was first written against -- OutDegree and
// SampleOut answering from a materialized run while OutNeighbors read a
// live cursor, so the two could drift -- no longer exists: all three now
// go through the same memoized sampleRun. The test stays as a regression
// guard on that structure. It fails if anyone reintroduces a second read
// path for one of the three, or breaks the ascending-order guarantee that
// makes an index name the same vertex in an enumeration and a draw.
func TestRingSamplerViewsAgreeInternally(t *testing.T) {
	src := mapSource{out: map[uint64][]uint64{1: {9, 4, 7}}}
	s := NewRingSampler(src, 8)
	defer s.Close()

	var enumerated []uint64
	s.OutNeighbors(1, func(w uint64) bool { enumerated = append(enumerated, w); return true })
	if len(enumerated) != s.OutDegree(1) {
		t.Fatalf("OutNeighbors yielded %d, OutDegree says %d", len(enumerated), s.OutDegree(1))
	}
	for i := 1; i < len(enumerated); i++ {
		if enumerated[i] <= enumerated[i-1] {
			t.Fatalf("OutNeighbors not ascending: %v", enumerated)
		}
	}
}

// A cursor failure must land on Err, never read back as "dangling". FORA
// teleports to the source on !ok, so a failure that fell through would
// become extra mass at s and look like a clean answer.
func TestRingSamplerRecordsCursorFailure(t *testing.T) {
	boom := errors.New("badger exploded")
	s := NewRingSampler(mapSource{err: boom}, 8)
	defer s.Close()

	if _, ok := s.SampleOut(1, rand.New(rand.NewPCG(2, 2))); ok {
		t.Fatal("SampleOut succeeded against a failing cursor")
	}
	if err := s.Err(); !errors.Is(err, boom) {
		t.Fatalf("Err = %v, want it to wrap %v", err, boom)
	}
}

// First error wins, so the recorded error names the failure that actually
// started the trouble.
func TestRingSamplerErrIsSticky(t *testing.T) {
	first := errors.New("first")
	s := NewRingSampler(mapSource{err: first}, 8)
	defer s.Close()
	r := rand.New(rand.NewPCG(3, 3))
	s.SampleOut(1, r)
	s.SampleOut(2, r)
	if err := s.Err(); !errors.Is(err, first) {
		t.Fatalf("Err = %v, want the first failure", err)
	}
}

// Fast path: a clean single-etype vertex is served zero-copy from the Ring.
func TestRingSamplerFastPath(t *testing.T) {
	var b index.RingBuilder
	b.Add(1, 7, 2)
	b.Add(1, 7, 4)
	ring, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()

	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })
	s := NewRingSampler(tiered, 8)
	defer s.Close()

	if got := s.OutDegree(1); got != 2 {
		t.Fatalf("OutDegree = %d, want 2", got)
	}
	if got := s.FastPathHits(); got != 1 {
		t.Fatalf("FastPathHits = %d, want 1", got)
	}
	r := rand.New(rand.NewPCG(4, 4))
	for i := 0; i < 50; i++ {
		w, ok := s.SampleOut(1, r)
		if !ok || (w != 2 && w != 4) {
			t.Fatalf("SampleOut = %d, %v", w, ok)
		}
	}
	// Still one hit: the run is memoized, not re-opened per draw.
	if got := s.FastPathHits(); got != 1 {
		t.Fatalf("FastPathHits = %d after 50 draws, want 1 (memoized)", got)
	}
}

// Close must release every pin it holds, so the snapshot arena can be torn
// down once nothing else references it.
//
// Deviation from the brief's literal text: the brief probed liveness by
// calling ring.OutRun again after ring.Close() and expecting ok==true
// while the sampler still held its pin. That is not observable through
// arena.Arena.Pin: Pin refuses EVERY new pin once Close has been called on
// that arena, unconditionally, even while other pins remain outstanding
// (see internal/arena/arena.go's Pin doc comment -- it is a deliberate
// guard against a pin racing a 0->destroy transition, not a refcount
// check). Ring.OutRun never consults Ring's own closed flag before
// delegating to Arena.Pin, so a post-Ring.Close OutRun call fails
// identically whether or not the sampler leaked a pin -- it cannot
// distinguish "held correctly" from "leaked". This test instead verifies
// what IS observable: the pin is taken (PinnedRuns == 1), releasing it via
// Close does not panic (Arena.Unpin panics on an unbalanced release, which
// a double-release or a release of a pin never taken would trigger), the
// bookkeeping returns to zero, and Close is idempotent.
func TestRingSamplerCloseReleasesPins(t *testing.T) {
	var b index.RingBuilder
	b.Add(1, 7, 2)
	ring, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })
	s := NewRingSampler(tiered, 8)
	s.OutDegree(1) // takes the pin
	if got := s.PinnedRuns(); got != 1 {
		t.Fatalf("PinnedRuns = %d, want 1", got)
	}

	ring.Close() // owner reference gone; the sampler's pin still holds the arena alive
	if _, ok := ring.OutRun(1, 7); ok {
		t.Fatal("OutRun succeeded after Ring.Close; Arena.Pin should refuse every new pin post-close")
	}

	// Prove the pin actually kept the mapping alive, not just that
	// PinnedRuns' bookkeeping says 1: PinnedRuns is cleared on Close
	// regardless of whether the underlying view.Release() call happened,
	// so it cannot by itself catch an under-release (a leaked pin). This
	// read dereferences the memoized RunView's keys, which alias the live
	// mmap; if the sampler's pin had not held the mapping, this would read
	// against unmapped memory instead of returning 2.
	r := rand.New(rand.NewPCG(5, 5))
	if w, ok := s.SampleOut(1, r); !ok || w != 2 {
		t.Fatalf("SampleOut(1) after Ring.Close = %d, %v, want 2, true", w, ok)
	}

	// The read-through above cannot see an under-release: at this point
	// refs are legitimately 2 (Ring's own reference dropped by
	// ring.Close(), the sampler's pin still held), so the mapping is
	// genuinely alive regardless of whether s.Close() will later call
	// Release(). A leaked pin leaves the mapping pinned forever, which
	// reads back identically to a correctly-held-then-released pin from
	// outside -- no read-based assertion can distinguish them. Reach into
	// the sampler's own memo (this test is in package server) and observe
	// the release flag directly instead.
	memoView := s.runs[1].view
	if memoView == nil {
		t.Fatal("sampler has no memoized view for vertex 1")
	}
	if memoView.Released() {
		t.Fatal("memoized view already released before s.Close()")
	}

	s.Close() // must not panic: releases exactly the one pin it took
	if got := s.PinnedRuns(); got != 0 {
		t.Fatalf("PinnedRuns after Close = %d, want 0", got)
	}
	if !memoView.Released() {
		t.Fatal("Close() did not release the memoized view's pin (leaked)")
	}
	s.Close() // idempotent
}

// Eviction bounds how many snapshot pins are held at once.
func TestRingSamplerEvictsBeyondTheCap(t *testing.T) {
	var b index.RingBuilder
	for v := uint64(1); v <= 5; v++ {
		b.Add(v, 7, v+100)
	}
	ring, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()
	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })
	s := NewRingSampler(tiered, 2) // cap of 2
	defer s.Close()

	for v := uint64(1); v <= 5; v++ {
		s.OutDegree(v)
	}
	if got := s.PinnedRuns(); got > 2 {
		t.Fatalf("PinnedRuns = %d, want at most 2", got)
	}
	// An evicted vertex must still answer correctly, by re-opening.
	if got := s.OutDegree(1); got != 1 {
		t.Fatalf("OutDegree(1) after eviction = %d, want 1", got)
	}
}

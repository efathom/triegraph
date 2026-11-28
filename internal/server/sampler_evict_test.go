package server

import (
	"math/rand/v2"
	"testing"

	"triegraph/internal/analytics"
	"triegraph/internal/exec"
)

// Eviction must cost O(1) per evicted run, not a scan of the pinned set.
//
// It used to scan every pinned run (a map lookup each) to find the least
// recently used one, on every open past the cap. At the old default cap
// of 1024 that was ~1024 lookups per vertex a walk touched for the first
// time -- or touched again after it was evicted, which on a graph much larger
// than the cap is most of them. `bench ssppr` on a 335k-vertex graph ran
// for over ten minutes on the warm (snapshot) path against about a minute
// on the cold one, with the CPU in evict.
func TestEvictionCostIsIndependentOfTheCap(t *testing.T) {
	const n = uint64(20000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(31, 37)), int(n), 3)
	ring := ringFromGraph(t, g, n)
	defer ring.Close()
	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })

	const maxPins = 1024
	s := NewRingSampler(tiered, maxPins)
	defer s.Close()

	// Touch every vertex twice in a stride order, so the second pass
	// re-opens what the first evicted.
	for pass := 0; pass < 2; pass++ {
		for v := uint64(1); v < n; v++ {
			_ = s.OutDegree((v * 7919) % n)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	if got := s.PinnedRuns(); got > maxPins {
		t.Fatalf("PinnedRuns = %d, want <= %d", got, maxPins)
	}
	evictions, examined := s.evictStats()
	if evictions < 10*maxPins {
		t.Fatalf("only %d evictions: the fixture did not exercise eviction", evictions)
	}
	if per := float64(examined) / float64(evictions); per > 2 {
		t.Fatalf("eviction examined %.1f candidates per evicted run (cap %d), want O(1)", per, maxPins)
	}
}

// LRU, not LRO: a run touched since it was opened survives eviction of
// runs opened after it but not touched since.
func TestEvictionDropsTheLeastRecentlyUsedRun(t *testing.T) {
	const n = uint64(2000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(41, 43)), int(n), 3)
	ring := ringFromGraph(t, g, n)
	defer ring.Close()
	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })

	const maxPins = 4
	s := NewRingSampler(tiered, maxPins)
	defer s.Close()

	// Vertices with a non-empty run (empty ones hold no pin).
	var vs []uint64
	for v := uint64(1); v < n && len(vs) < maxPins+1; v++ {
		if s.OutDegree(v) > 0 {
			vs = append(vs, v)
		}
	}
	if len(vs) < maxPins+1 {
		t.Fatalf("fixture has only %d non-empty runs", len(vs))
	}
	s.Close()
	s = NewRingSampler(tiered, maxPins)
	defer s.Close()

	for _, v := range vs[:maxPins] {
		_ = s.OutDegree(v)
	}
	_ = s.OutDegree(vs[0])       // vs[0] is now the most recently used
	_ = s.OutDegree(vs[maxPins]) // evicts vs[1], the least recently used
	s.mu.Lock()
	_, kept0 := s.runs[vs[0]]
	_, kept1 := s.runs[vs[1]]
	s.mu.Unlock()
	if !kept0 || kept1 {
		t.Fatalf("after touching vs[0]: vs[0] kept=%v (want true), vs[1] kept=%v (want false)", kept0, kept1)
	}
}

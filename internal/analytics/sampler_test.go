package analytics

import (
	"math"
	"math/rand/v2"
	"testing"
)

func fixtureGraph() MapGraph {
	return NewMapGraph(map[uint64][]uint64{
		0: {3, 1, 2}, // deliberately unsorted: the sampler must sort
		1: {2},
		2: {0},
		3: {},
	})
}

// The three views a sampler exposes must agree with each other. Nothing
// reports an error when they disagree -- the push phase divides residue by
// OutDegree and the walk phase draws with SampleOut, so a mismatch silently
// biases the estimate.
func TestGraphSamplerViewsAgree(t *testing.T) {
	s := NewGraphSampler(fixtureGraph())
	defer s.Close()
	r := rand.New(rand.NewPCG(1, 2))

	for v := uint64(0); v < 4; v++ {
		var enumerated []uint64
		s.OutNeighbors(v, func(w uint64) bool {
			enumerated = append(enumerated, w)
			return true
		})
		if got := s.OutDegree(v); got != len(enumerated) {
			t.Fatalf("vertex %d: OutDegree %d, OutNeighbors yielded %d",
				v, got, len(enumerated))
		}
		set := map[uint64]bool{}
		for _, w := range enumerated {
			set[w] = true
		}
		for i := 0; i < 50; i++ {
			w, ok := s.SampleOut(v, r)
			if len(enumerated) == 0 {
				if ok {
					t.Fatalf("vertex %d is dangling but SampleOut returned %d", v, w)
				}
				continue
			}
			if !ok {
				t.Fatalf("vertex %d has %d out-edges but SampleOut said dangling",
					v, len(enumerated))
			}
			if !set[w] {
				t.Fatalf("vertex %d: SampleOut returned %d, not in %v", v, w, enumerated)
			}
		}
	}
}

// Enumeration order must be sorted, so an index drawn from a Ring run and
// an index drawn from this sampler name the same vertex. Task 10's
// equivalence test rests on it.
func TestGraphSamplerEnumeratesSorted(t *testing.T) {
	s := NewGraphSampler(fixtureGraph())
	defer s.Close()
	var got []uint64
	s.OutNeighbors(0, func(w uint64) bool { got = append(got, w); return true })
	want := []uint64{1, 2, 3}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

// Draws must be uniform over the out-neighbours.
func TestGraphSamplerDrawsUniformly(t *testing.T) {
	s := NewGraphSampler(fixtureGraph())
	defer s.Close()
	r := rand.New(rand.NewPCG(9, 9))
	const draws = 60_000
	counts := map[uint64]int{}
	for i := 0; i < draws; i++ {
		w, ok := s.SampleOut(0, r)
		if !ok {
			t.Fatal("vertex 0 reported dangling")
		}
		counts[w]++
	}
	for _, w := range []uint64{1, 2, 3} {
		got := float64(counts[w]) / draws
		if math.Abs(got-1.0/3) > 0.01 {
			t.Fatalf("vertex %d drawn %.4f of the time, want ~0.3333 (%v)", w, got, counts)
		}
	}
}

// FORA must report the work it did; Tasks 8 and 11 consume these.
func TestFORAReportsCostCounters(t *testing.T) {
	g := randomGraph(rand.New(rand.NewPCG(3, 4)), 150, 0.06)
	s := NewGraphSampler(g)
	defer s.Close()
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1.0 / 150, Pf: 0.1}

	_, res := FORA(s, 0, 150, g.Edges(), cfg, rand.New(rand.NewPCG(7, 8)))
	if res.PushEdges == 0 {
		t.Fatal("PushEdges = 0: the push phase did no work")
	}
	if res.WalkSteps == 0 || res.Walks == 0 {
		t.Fatalf("Walks = %d, WalkSteps = %d: the walk phase did no work",
			res.Walks, res.WalkSteps)
	}
	if res.RMax <= 0 {
		t.Fatalf("RMax = %g, want positive", res.RMax)
	}
	if res.RMaxSource == "" {
		t.Fatal("RMaxSource is empty: the threshold's provenance must be recorded")
	}
}

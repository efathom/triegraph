package sampling

import (
	"math/rand/v2"
	"testing"

	"triegraph/internal/rpc"
)

// fakeSampler is a fixed adjacency: every vertex v has out-neighbours
// v*10+1 .. v*10+deg(v). Walks, when enabled, land on v*100.
type fakeSampler struct {
	deg   map[uint64]int
	walks bool
}

func (f fakeSampler) OutDegree(v uint64) int { return f.deg[v] }
func (f fakeSampler) OutNeighbors(v uint64, yield func(uint64) bool) {
	for i := 1; i <= f.deg[v]; i++ {
		if !yield(v*10 + uint64(i)) {
			return
		}
	}
}
func (f fakeSampler) SampleOut(v uint64, rng *rand.Rand) (uint64, bool) {
	d := f.deg[v]
	if d == 0 {
		return 0, false
	}
	return v*10 + 1 + uint64(rng.IntN(d)), true
}
func (f fakeSampler) SampleWalk(v uint64, _ float64, _ *rand.Rand) (uint64, bool) {
	if !f.walks {
		return 0, false
	}
	return v * 100, true
}
func (f fakeSampler) Close() {}

func TestUniformWithReplacementDrawsKPerVertex(t *testing.T) {
	s := fakeSampler{deg: map[uint64]int{1: 3, 2: 0, 3: 1}}
	edges := sampleHop(s, 1, []uint64{1, 2, 3}, []uint64{1, 2, 3}, HopParams{K: 4, RNGSeed: 9, WithReplacement: true})
	per := map[uint64]int{}
	for _, e := range edges {
		per[e.Src]++
		if e.Dst/10 != e.Src {
			t.Errorf("edge %d->%d is not in the adjacency", e.Src, e.Dst)
		}
		if e.Seed != e.Src {
			t.Errorf("edge %+v carries the wrong seed", e)
		}
	}
	if per[1] != 4 || per[2] != 0 || per[3] != 4 {
		t.Errorf("draws per vertex = %v, want 1:4 2:0 3:4 (with replacement, degree-1 repeats)", per)
	}
}

func TestUniformWithoutReplacementDrawsMinKDegreeDistinct(t *testing.T) {
	s := fakeSampler{deg: map[uint64]int{1: 3, 3: 10}}
	edges := sampleHop(s, 1, []uint64{1, 3}, []uint64{1, 3}, HopParams{K: 4, RNGSeed: 9})
	seen := map[uint64]map[uint64]bool{1: {}, 3: {}}
	for _, e := range edges {
		if seen[e.Src][e.Dst] {
			t.Errorf("edge %d->%d drawn twice without replacement", e.Src, e.Dst)
		}
		seen[e.Src][e.Dst] = true
		if e.Dst/10 != e.Src {
			t.Errorf("edge %d->%d is not in the adjacency", e.Src, e.Dst)
		}
	}
	if len(seen[1]) != 3 || len(seen[3]) != 4 {
		t.Errorf("distinct draws = 1:%d 3:%d, want 3 and 4", len(seen[1]), len(seen[3]))
	}
}

func TestHopIsDeterministicForASeed(t *testing.T) {
	s := fakeSampler{deg: map[uint64]int{1: 50, 2: 50}}
	p := HopParams{K: 5, RNGSeed: 42, Policy: rpc.Policy_UNIFORM, WithReplacement: true}
	a := sampleHop(s, 7, []uint64{1, 2}, []uint64{1, 2}, p)
	b := sampleHop(s, 7, []uint64{1, 2}, []uint64{1, 2}, p)
	if len(a) != len(b) {
		t.Fatal("different lengths")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("draw %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
	p.RNGSeed = 43
	c := sampleHop(s, 7, []uint64{1, 2}, []uint64{1, 2}, p)
	same := 0
	for i := range a {
		if a[i] == c[i] {
			same++
		}
	}
	if same == len(a) {
		t.Error("two seeds produced the same draws")
	}
}

func TestPPRUsesTheWalkTableAndFallsBackToUniform(t *testing.T) {
	deg := map[uint64]int{1: 3}
	p := HopParams{K: 2, RNGSeed: 1, Policy: rpc.Policy_PPR_BIASED}
	withTable := sampleHop(fakeSampler{deg: deg, walks: true}, 1, []uint64{1}, []uint64{1}, p)
	if len(withTable) != 2 || withTable[0].Dst != 100 || withTable[1].Dst != 100 {
		t.Errorf("with a walk table: %+v, want two walk endpoints at 100", withTable)
	}
	without := sampleHop(fakeSampler{deg: deg}, 1, []uint64{1}, []uint64{1}, p)
	if len(without) != 2 {
		t.Fatalf("without a walk table: %+v, want two uniform draws", without)
	}
	for _, e := range without {
		if e.Dst/10 != 1 {
			t.Errorf("fallback edge %+v is not a neighbour", e)
		}
	}
}

func TestHopCarriesHopAndSeedThrough(t *testing.T) {
	s := fakeSampler{deg: map[uint64]int{5: 1}}
	edges := sampleHop(s, 1, []uint64{5}, []uint64{99}, HopParams{K: 1, RNGSeed: 1, Hop: 2})
	if len(edges) != 1 || edges[0].Seed != 99 || edges[0].Hop != 2 || edges[0].Src != 5 {
		t.Errorf("got %+v", edges)
	}
}

package hdrf

import (
	"math/rand"
	"testing"
)

// twoClusters builds a graph with two dense communities joined by a few
// edges. A placement worth having puts each community in one partition.
func twoClusters(n int) [][2]uint64 {
	r := rand.New(rand.NewSource(7))
	var edges [][2]uint64
	for c := 0; c < 2; c++ {
		base := uint64(c * n)
		for i := 0; i < n*6; i++ {
			u := base + uint64(r.Intn(n))
			v := base + uint64(r.Intn(n))
			if u != v {
				edges = append(edges, [2]uint64{u, v})
			}
		}
	}
	// A handful of bridges, so the right answer is "two partitions", not
	// "one graph that happens to split".
	for i := 0; i < 5; i++ {
		edges = append(edges, [2]uint64{uint64(r.Intn(n)), uint64(n + r.Intn(n))})
	}
	return edges
}

// THE POINT: locality-aware placement must cut fewer edges than hashing.
// This mirrors TestHDRFBeatsRandomRF, with cut fraction in place of
// replication factor — the same quantity (what the partitioning costs at
// traversal time) under the model this system actually implements.
func TestPlacementCutsFewerEdgesThanHashing(t *testing.T) {
	edges := twoClusters(200)
	p := NewPlacer(PlacerConfig{NumPartitions: 2})
	for _, e := range edges {
		p.Observe(e[0], e[1])
	}
	place := p.Placement()

	hashed := map[uint64]int{}
	for _, e := range edges {
		for _, v := range e {
			hashed[v] = int(v % 2)
		}
	}

	got := p.CutFraction(edges, place)
	base := p.CutFraction(edges, hashed)
	t.Logf("cut fraction: HDRF placement %.3f, hash %.3f", got, base)
	// The bar is "better than hashing", not "near-optimal". A perfect
	// separation of this fixture would cut ~0.002; streaming partitioners
	// do not get close, and the Placer doc says why. Asserting a tight
	// bound here would be asserting something this class of algorithm
	// cannot deliver.
	if got >= base {
		t.Errorf("HDRF placement cut %.3f of edges, hashing cut %.3f; "+
			"locality-aware placement must do better or it is not worth the pass", got, base)
	}
}

// Balance is a hard requirement. A placement that put everything in one
// partition would have a perfect cut fraction and be worthless.
func TestPlacementStaysBalanced(t *testing.T) {
	edges := twoClusters(200)
	p := NewPlacer(PlacerConfig{NumPartitions: 4})
	for _, e := range edges {
		p.Observe(e[0], e[1])
	}
	place := p.Placement()

	counts := make([]int, 4)
	for _, pid := range place {
		counts[pid]++
	}
	lo, hi := counts[0], counts[0]
	for _, c := range counts[1:] {
		if c < lo {
			lo = c
		}
		if c > hi {
			hi = c
		}
	}
	total := len(place)
	ideal := float64(total) / 4
	if float64(hi) > ideal*(1+DefaultBalanceTolerance)+1 {
		t.Errorf("partition sizes %v: fullest holds %d, ideal %.0f (tolerance %.0f%%)",
			counts, hi, ideal, DefaultBalanceTolerance*100)
	}
	if lo == 0 {
		t.Errorf("partition sizes %v: a partition got nothing", counts)
	}
}

// Every observed vertex is placed. A vertex with no home is a vertex the
// write pass cannot allocate an id for.
func TestPlacementCoversEveryVertex(t *testing.T) {
	edges := twoClusters(50)
	p := NewPlacer(PlacerConfig{NumPartitions: 3})
	seen := map[uint64]struct{}{}
	for _, e := range edges {
		p.Observe(e[0], e[1])
		seen[e[0]] = struct{}{}
		seen[e[1]] = struct{}{}
	}
	place := p.Placement()
	for v := range seen {
		pid, ok := place[v]
		if !ok {
			t.Fatalf("vertex %d was observed but not placed", v)
		}
		if pid < 0 || pid >= 3 {
			t.Fatalf("vertex %d placed in partition %d, out of range", v, pid)
		}
	}
	if len(place) != len(seen) {
		t.Errorf("placed %d vertices, observed %d", len(place), len(seen))
	}
}

// Deterministic: the same edge stream must give the same placement, or two
// runs of the same load produce two different graphs.
func TestPlacementIsDeterministic(t *testing.T) {
	edges := twoClusters(100)
	run := func() map[uint64]int {
		p := NewPlacer(PlacerConfig{NumPartitions: 3})
		for _, e := range edges {
			p.Observe(e[0], e[1])
		}
		return p.Placement()
	}
	a, b := run(), run()
	if len(a) != len(b) {
		t.Fatalf("two runs placed %d and %d vertices", len(a), len(b))
	}
	for v, pa := range a {
		if pb := b[v]; pa != pb {
			t.Fatalf("vertex %d placed in %d then %d; placement is not deterministic", v, pa, pb)
		}
	}
}

// A single partition is a legal degenerate case: everything goes to 0.
func TestPlacementWithOnePartition(t *testing.T) {
	p := NewPlacer(PlacerConfig{NumPartitions: 1})
	p.Observe(1, 2)
	for v, pid := range p.Placement() {
		if pid != 0 {
			t.Errorf("vertex %d placed in partition %d with one partition", v, pid)
		}
	}
}

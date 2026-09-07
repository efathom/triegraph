package index

import (
	"math"
	"math/rand/v2"
	"testing"
)

// walkFixture: a 5-vertex graph with one hub and one dangling vertex, so a
// walk from vertex 1 can reach every vertex and can also hit the teleport.
//
//	1 -> 2, 3
//	2 -> 4
//	3 -> 4
//	4 -> 1, 5
//	5 -> (dangling)
func walkFixture(t *testing.T) *Ring {
	t.Helper()
	var b RingBuilder
	for _, e := range [][2]uint64{{1, 2}, {1, 3}, {2, 4}, {3, 4}, {4, 1}, {4, 5}} {
		b.Add(e[0], 0, e[1])
	}
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

// liveWalks runs the same alpha-terminated walk the table pre-samples, live
// against the Ring, and returns the endpoint distribution.
func liveWalks(t *testing.T, r *Ring, start uint64, alpha float64, n int, rng *rand.Rand) map[uint64]float64 {
	t.Helper()
	counts := map[uint64]int{}
	for i := 0; i < n; i++ {
		cur := start
		for rng.Float64() >= alpha {
			v, ok := r.OutRun(cur, 0)
			if !ok {
				cur = start // dangling: teleport to the walk's origin
				continue
			}
			cur = v.At(rng.IntN(v.Len()))
			v.Release()
		}
		counts[cur]++
	}
	out := make(map[uint64]float64, len(counts))
	for v, c := range counts {
		out[v] = float64(c) / float64(n)
	}
	return out
}

// A pre-sampled walk must be drawn from the same distribution as a live one.
// If it is not, every PPR estimate served from the table is biased, and
// nothing downstream can tell — the answer still looks like a clean run.
func TestWalkTableMatchesLiveWalkDistribution(t *testing.T) {
	r := walkFixture(t)
	const (
		alpha = 0.2
		n     = 40000
		start = uint64(1)
	)

	tbl, err := BuildWalkTable(r, WalkTableConfig{
		Alpha: alpha, WalksPerVertex: n, Epoch: 7,
	}, rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	view, ok := tbl.Walks(start)
	if !ok {
		t.Fatalf("no table entry for vertex %d, which has out-edges", start)
	}
	defer view.Release()
	if view.Len() != n {
		t.Fatalf("entry holds %d endpoints, want %d", view.Len(), n)
	}
	if view.Epoch() != 7 {
		t.Errorf("entry epoch = %d, want 7 — the compaction it was sampled at", view.Epoch())
	}

	sampled := map[uint64]float64{}
	for i := 0; i < view.Len(); i++ {
		sampled[view.At(i)]++
	}
	for v := range sampled {
		sampled[v] /= float64(n)
	}

	// A different seed, so agreement is about the distribution and not about
	// replaying one RNG stream.
	live := liveWalks(t, r, start, alpha, n, rand.New(rand.NewPCG(99, 100)))

	// Two independent estimates of the same probability at n=40000 have a
	// combined standard error under 0.0036 for any p, so 0.02 is more than
	// five sigma: wide enough never to flake, tight enough that a walk that
	// terminated on the wrong side of alpha, or teleported to the wrong
	// vertex, moves a mass far larger than this.
	const band = 0.02
	seen := map[uint64]bool{}
	for v, p := range live {
		seen[v] = true
		if math.Abs(sampled[v]-p) > band {
			t.Errorf("endpoint %d: table %.4f, live %.4f (band %.2f)", v, sampled[v], p, band)
		}
	}
	for v, p := range sampled {
		if !seen[v] && p > band {
			t.Errorf("endpoint %d appears in %.4f of table walks and never in a live walk", v, p)
		}
	}
	t.Logf("endpoint distribution (table vs live): %v / %v", sampled, live)
}

// A start vertex with no entry must report a MISS, never an empty view. An
// empty view is an answer — "this walk ends where it started, always" — and
// it would bias every estimate toward the source with nothing to show for it.
// The caller's response to a miss is to walk live, which is correct by
// construction.
func TestWalkTableReportsAMissForAnAbsentStart(t *testing.T) {
	r := walkFixture(t)
	tbl, err := BuildWalkTable(r, WalkTableConfig{Alpha: 0.2, WalksPerVertex: 8, Epoch: 1},
		rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// Vertex 5 is dangling: it has no out-run, so the Ring has nothing to
	// sample from and the table holds no entry for it. Vertex 999 is not in
	// the graph at all. Both are misses, and neither is an empty walk.
	for _, v := range []uint64{5, 999} {
		if view, ok := tbl.Walks(v); ok {
			view.Release()
			t.Errorf("vertex %d reported a table hit; it has no out-edges in this snapshot", v)
		}
	}
	if got := tbl.Starts(); got != 4 {
		t.Errorf("table covers %d start vertices, want 4 (1..4; vertex 5 is dangling)", got)
	}
}

// The view holds exactly one pin for its whole life and releases it exactly
// once, matching RunView. An under-release is invisible from the outside —
// the mapping simply stays alive — so the discipline is asserted directly.
func TestWalkViewReleaseIsIdempotent(t *testing.T) {
	r := walkFixture(t)
	tbl, err := BuildWalkTable(r, WalkTableConfig{Alpha: 0.2, WalksPerVertex: 4, Epoch: 1},
		rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	view, ok := tbl.Walks(1)
	if !ok {
		t.Fatal("no entry for vertex 1")
	}
	if view.Released() {
		t.Fatal("a fresh view reports itself released")
	}
	view.Release()
	view.Release() // idempotent: an evicting cache must not have to track this
	if !view.Released() {
		t.Fatal("Release did not mark the view released")
	}
}

// A config that asks for no walks is a table that can only answer "the walk
// ends where it started", which is exactly the empty-view hazard above
// wearing a different hat. It must be refused at build time.
func TestBuildWalkTableRejectsAnEmptyBudget(t *testing.T) {
	r := walkFixture(t)
	if _, err := BuildWalkTable(r, WalkTableConfig{Alpha: 0.2, WalksPerVertex: 0}, rand.New(rand.NewPCG(1, 2))); err == nil {
		t.Error("a zero walk budget was accepted")
	}
	if _, err := BuildWalkTable(r, WalkTableConfig{Alpha: 0, WalksPerVertex: 4}, rand.New(rand.NewPCG(1, 2))); err == nil {
		t.Error("a zero termination probability was accepted; the walk would never end")
	}
}

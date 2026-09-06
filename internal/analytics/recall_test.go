package analytics

import (
	"math/rand/v2"
	"testing"
)

// The M3 exit gate: FORA's top-20 must recall at least 95% of exact PPR's
// top-20. Deterministic seed, pinned cost ratio -- a gate that moves run to
// run is not a gate.
func TestFORARecallAtTwentyMeetsTheExitGate(t *testing.T) {
	const n = 20_000
	g := PowerLawGraph(rand.New(rand.NewPCG(31, 41)), n, 3)
	smp := NewGraphSampler(g)
	defer smp.Close()

	cfg := SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5,
		Delta: 1.0 / n, Pf: 1.0 / n,
		Tuner: NewTuner(1.0),
	}
	// n/2 rather than 0: vertex 0 is PowerLawGraph's root and is only ever
	// an attachment target, so it always has out-degree 0. A dangling
	// source teleports straight back to itself under teleport-to-source,
	// degenerating exact PPR to a single-entry {src: 1.0} -- no k=20
	// ranking to recall against. n/2 is mid-graph: for every i >= 1 the
	// generator draws a target from a non-empty multiset and the w == v
	// guard cannot exclude every candidate, so out-degree is always >= 1.
	const src = uint64(n / 2)

	exact := ExactPPR(smp, src, cfg.Alpha)
	if smp.OutDegree(src) == 0 {
		t.Fatalf("src %d is dangling: the fixture degenerated, exact PPR collapses to a single vertex", src)
	}
	if len(exact) < 20 {
		t.Fatalf("exact reference has only %d entries: too small for recall@20 to mean anything", len(exact))
	}
	est, res := FORA(smp, src, n, g.Edges(), cfg, rand.New(rand.NewPCG(59, 26)))

	recall := RecallAtK(est, exact, 20)
	t.Logf("recall@20 = %.3f, r_max = %g (%s), push edges = %d, walks = %d, steps = %d",
		recall, res.RMax, res.RMaxSource, res.PushEdges, res.Walks, res.WalkSteps)
	if recall < 0.95 {
		t.Fatalf("recall@20 = %.3f, gate requires >= 0.95", recall)
	}
}

// TestFORARecallAtTwentyMeetsTheExitGate's tuned r_max (~2.9e-6) sits four
// to five orders of magnitude below any top-20 vertex's true PPR (0.006 to
// 0.29), so the push phase alone resolves the whole top-20 ranking before
// meaningful residue ever reaches the walk phase -- that gate would still
// score 1.000 with SampleOut returning a fixed neighbour, a walk
// teleporting to the wrong vertex, or omega computed wrongly. This test
// forces the answer through the Monte Carlo half instead: an explicit
// large RMax override starves the push (the default run above produces
// 2058 push edges; this one produces 0) so nearly all residue survives to
// be walked. r_max is a pure cost knob -- the epsilon/p_f guarantee holds
// at any value -- so a correct walk phase must still clear 0.95 here.
func TestFORARecallAtTwentyWithTheWalkPhaseCarryingTheAnswer(t *testing.T) {
	const n = 20_000
	g := PowerLawGraph(rand.New(rand.NewPCG(31, 41)), n, 3)
	smp := NewGraphSampler(g)
	defer smp.Close()

	cfg := SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5,
		Delta: 1.0 / n, Pf: 1.0 / n,
		RMax: 1.0, // starves the push: no residue/degree ratio on this graph exceeds 1.
	}
	const src = uint64(n / 2) // same fixture as the production-tuned gate.

	exact := ExactPPR(smp, src, cfg.Alpha)
	if smp.OutDegree(src) == 0 {
		t.Fatalf("src %d is dangling: the fixture degenerated, exact PPR collapses to a single vertex", src)
	}
	if len(exact) < 20 {
		t.Fatalf("exact reference has only %d entries: too small for recall@20 to mean anything", len(exact))
	}
	est, res := FORA(smp, src, n, g.Edges(), cfg, rand.New(rand.NewPCG(59, 26)))

	recall := RecallAtK(est, exact, 20)
	t.Logf("walk-dominant: recall@20 = %.3f, push edges = %d, walks = %d, steps = %d",
		recall, res.PushEdges, res.Walks, res.WalkSteps)

	// The push contributed almost nothing (measured: 0 edges here, vs 2058
	// in the production-tuned gate above).
	if res.PushEdges >= 100 {
		t.Fatalf("push edges = %d, want < 100: the push is doing real work, this run is not walk-dominant", res.PushEdges)
	}
	// The walks did substantial work, not a token amount (measured:
	// ~1.98M walks, ~7.9M steps).
	if res.Walks < 500_000 {
		t.Fatalf("walks = %d, want >= 500,000: too little walk work for this to be a meaningful walk-phase test", res.Walks)
	}
	if res.WalkSteps < 2_000_000 {
		t.Fatalf("walk steps = %d, want >= 2,000,000: too little walk work for this to be a meaningful walk-phase test", res.WalkSteps)
	}
	// The answer is still right.
	if recall < 0.95 {
		t.Fatalf("recall@20 = %.3f, gate requires >= 0.95 even with the walk phase carrying the answer", recall)
	}
}

// RecallAtK itself must be right before it can gate anything.
func TestRecallAtK(t *testing.T) {
	exact := map[uint64]float64{1: 0.5, 2: 0.4, 3: 0.3, 4: 0.2}
	same := map[uint64]float64{1: 0.5, 2: 0.4, 3: 0.3, 4: 0.2}
	if got := RecallAtK(same, exact, 4); got != 1.0 {
		t.Fatalf("identical rankings: recall = %v, want 1", got)
	}
	// Top-2 of est is {9, 1}; top-2 of exact is {1, 2}. Overlap = {1}.
	est := map[uint64]float64{9: 0.9, 1: 0.5, 2: 0.1}
	if got := RecallAtK(est, exact, 2); got != 0.5 {
		t.Fatalf("recall = %v, want 0.5", got)
	}
	if got := RecallAtK(nil, exact, 2); got != 0 {
		t.Fatalf("empty estimate: recall = %v, want 0", got)
	}
	if got := RecallAtK(est, nil, 2); got != 0 {
		t.Fatalf("empty reference: recall = %v, want 0", got)
	}
}

// The generator must actually produce a skewed degree distribution -- a
// recall gate on a near-regular graph tests almost nothing, because every
// vertex's PPR is about the same and any ranking scores well.
func TestPowerLawGraphIsSkewed(t *testing.T) {
	g := PowerLawGraph(rand.New(rand.NewPCG(1, 2)), 5000, 3)
	maxIn := 0
	in := map[uint64]int{}
	for v := uint64(0); v < 5000; v++ {
		g.OutNeighbors(v, func(w uint64) bool { in[w]++; return true })
	}
	for _, c := range in {
		if c > maxIn {
			maxIn = c
		}
	}
	if maxIn < 100 {
		t.Fatalf("max in-degree %d: the graph is not hub-heavy enough to be a real gate", maxIn)
	}
}

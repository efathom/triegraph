package hdrf

import "testing"

// Spec §6.2 claims degree counters may be rebuilt approximately after a
// coordinator failover because "balance/RF invariants hold under
// approximate degrees". That is a claim about this code, and it is the
// justification for checkpointing degrees asynchronously rather than
// through Raft. If it is false, the design is wrong and the time to find
// out is before anything depends on it.
//
// A failover is modelled as the harshest realistic case: the partitioner
// loses ALL degree state part-way through the stream and continues from
// zero.
func TestPlacementSurvivesLostDegreeState(t *testing.T) {
	edges := twoClusters(200)

	full := NewPlacer(PlacerConfig{NumPartitions: 4})
	for _, e := range edges {
		full.Observe(e[0], e[1])
	}
	clean := full.Placement()

	// Replay with an EARLY reset. Votes accumulated before it survive —
	// they are the checkpointed part — while the degree map that drives
	// C_REP does not.
	//
	// Early, at 1% of the stream, because a reset halfway through changes
	// nothing at all: by then the votes have converged and the test would
	// be asserting that a no-op is harmless. Measured, an early reset moves
	// about half the vertices to different partitions, which is what makes
	// the cut-fraction assertion below mean something.
	const resetAt = 20
	crashed := NewPlacer(PlacerConfig{NumPartitions: 4})
	for i, e := range edges {
		if i == resetAt {
			crashed.ResetDegrees()
		}
		crashed.Observe(e[0], e[1])
	}
	recovered := crashed.Placement()

	var moved int
	for v, pid := range recovered {
		if clean[v] != pid {
			moved++
		}
	}
	t.Logf("losing degree state moved %d of %d vertices", moved, len(recovered))
	if moved == 0 {
		t.Fatal("the reset changed nothing, so this test asserts nothing; " +
			"move it earlier in the stream")
	}

	cleanCut := full.CutFraction(edges, clean)
	recCut := crashed.CutFraction(edges, recovered)
	t.Logf("cut fraction: uninterrupted %.3f, after losing degree state %.3f",
		cleanCut, recCut)

	// Not "identical" — losing state must be allowed to cost something.
	// The claim under test is that it stays USABLE, so the bound is
	// generous and the point is that it does not collapse to hashing.
	if recCut > cleanCut*1.5+0.05 {
		t.Errorf("losing degree state took the cut fraction from %.3f to %.3f; "+
			"spec §6.2's async degree checkpoint is not a safe design", cleanCut, recCut)
	}

	// Balance must hold outright — it is computed from partition sizes,
	// which are not degree state and must not be lost.
	counts := make([]int, 4)
	for _, pid := range recovered {
		counts[pid]++
	}
	ideal := float64(len(recovered)) / 4
	for pid, c := range counts {
		if float64(c) > ideal*(1+DefaultBalanceTolerance)+1 {
			t.Errorf("after a reset, partition %d holds %d of %d vertices (ideal %.0f)",
				pid, c, len(recovered), ideal)
		}
	}
}

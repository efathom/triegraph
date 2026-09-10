package algo

import (
	"context"
	"testing"

	"triegraph/internal/pie"
)

// Two hubs facing each other across a partition boundary.
//
// Partition 1 owns hub 1 and locals 2..31; partition 2 owns hub 32 and locals
// 33..62. Hub 1's 30 out-edges all cross into partition 2's locals, each of
// which feeds hub 32; hub 32's 30 out-edges cross back into partition 1's
// locals, each of which feeds hub 1. Every boundary message in this graph
// therefore comes from a vertex of out-degree 30 — the shape a degree-scaled
// push threshold is supposed to exploit.
const (
	bvHub1     = uint64(1)
	bvHub2     = uint64(32)
	bvFanout   = 30
	bvVertices = 62
)

func boundaryVolumeGraph() map[uint64][]uint64 {
	g := map[uint64][]uint64{}
	for i := 0; i < bvFanout; i++ {
		g[bvHub1] = append(g[bvHub1], 33+uint64(i)) // hub 1 -> partition 2's locals
		g[bvHub2] = append(g[bvHub2], 2+uint64(i))  // hub 2 -> partition 1's locals
		g[2+uint64(i)] = []uint64{bvHub1}           // partition 1's locals -> hub 1
		g[33+uint64(i)] = []uint64{bvHub2}          // partition 2's locals -> hub 2
	}
	return g
}

func boundaryVolumeFragments() []pie.FragmentView {
	g := boundaryVolumeGraph()
	var p1, p2 []uint64
	for v := uint64(1); v <= 31; v++ {
		p1 = append(p1, v)
	}
	for v := uint64(32); v <= bvVertices; v++ {
		p2 = append(p2, v)
	}
	return []pie.FragmentView{
		crossPartitionFragment(1, g, p1, 2, p2),
		crossPartitionFragment(2, g, p2, 1, p1),
	}
}

func runBoundaryVolume(t *testing.T, pr PageRank, frags []pie.FragmentView, pids []pie.PartitionID) pie.Result[float64] {
	t.Helper()
	x := pie.NewInProc[float64](pids)
	res, err := pie.NewRuntime[float64, PRAgg](pie.Options{MaxSupersteps: 20000},
		pie.NewInProcBarrier[PRAgg](pids)).
		Run(context.Background(), pr, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func totalMass(ranks map[uint64]float64) float64 {
	var sum float64
	for _, r := range ranks {
		sum += r
	}
	return sum
}

// M3-5 set out to cut boundary volume with Delta-Push: hold a boundary
// residue until the delta accumulated since the last push crosses
// r_max*deg(v), and ship only the accumulation. It was implemented, measured,
// and removed, and this test is what the measurement left behind.
//
// It was measured two ways and lost both times.
//
// Holding a destination's arrears to K*r_max and dropping whatever never
// crossed reproduces, bit for bit, the run an undelta'd push at
// Tolerance = K*r_max produces: K=10 gave 1020 messages at mass 0.997105680,
// K=30 gave 780 at 0.989378272, K=100 gave 540 at 0.961019826 — the tol=1e-5,
// 3e-5 and 1e-4 rows below, exactly. It is a tolerance knob wearing a
// different name.
//
// Flushing the arrears when the run goes quiet, so no mass is lost at all,
// removes the accuracy cost and the volume saving with it: message count was
// invariant at K = 1, 5, 30 and 100 on 2-, 3- and 5-partition rings — 1440,
// 1980 and 3150 respectively, whatever K — while supersteps grew from 26 to
// 42. Every deferral was paid back one message later.
//
// The reason is structural, not a tuning failure. push already accumulates
// boundary residue per (destination, vertex) across every pass of the local
// fixpoint and emits it ONCE at the end of the superstep, so the "many small
// contributions, each shipped" that delta-thresholding targets does not exist
// here. The only contributions left to merge are those in DIFFERENT
// supersteps, and merging those cannot be had for free: the run must not
// terminate with arrears outstanding, so a held delta is always paid back —
// either as a message one superstep later (measured: volume unchanged,
// supersteps 26 -> 42) or as lost mass, which is precisely what raising
// Tolerance does.
//
// So boundary volume here is bought with accuracy and nothing else, and this
// test pins that. If a future push kernel breaks this curve — the same mass
// for materially fewer messages — this test fails, and that failure is the
// good news: it means the volume reduction Delta-Push was reaching for has
// actually been found.
func TestBoundaryVolumeIsBoughtOnlyWithAccuracy(t *testing.T) {
	pids := []pie.PartitionID{1, 2}

	// Measured on this fixture; deterministic across runs.
	//
	// RE-MEASURED when Tolerance became relative to the mean score 1/N
	// rather than an absolute per-vertex quantity. Every row's effective
	// cutoff is five times tighter on this five-vertex fixture, so every
	// row retains more mass and sends more messages than it did before.
	// The curve's SHAPE -- and this test's claim, that volume is bought
	// only with accuracy -- is unchanged; the numbers moved because the
	// knob means something different, not because the kernel does.
	want := []struct {
		tol      float64
		messages int
		mass     float64
	}{
		{1e-6, 2160, 0.999993981812},
		{3e-6, 1980, 0.999984042965},
		{1e-5, 1740, 0.999941440037},
		{3e-5, 1560, 0.999844730111},
		{1e-4, 1320, 0.999430182429},
	}

	prevMessages, prevMass := 1<<30, 2.0
	for _, w := range want {
		res := runBoundaryVolume(t, PageRank{Tolerance: w.tol}, boundaryVolumeFragments(), pids)
		mass := totalMass(res.Values)
		t.Logf("Tolerance %-6g -> %4d boundary messages over %2d supersteps, total mass %.12f",
			w.tol, res.Messages, res.Supersteps, mass)

		if res.Messages != w.messages {
			t.Errorf("Tolerance %g: %d boundary messages, want %d", w.tol, res.Messages, w.messages)
		}
		// 1e-9 is far tighter than the tolerance-scale differences between
		// adjacent rows, so a real change in what crosses the boundary moves
		// this even though the absolute masses are close.
		if diff := mass - w.mass; diff > 1e-9 || diff < -1e-9 {
			t.Errorf("Tolerance %g: total mass %.12f, want %.12f", w.tol, mass, w.mass)
		}

		// The trade-off itself: every message saved costs mass. A kernel that
		// broke this — fewer messages at the SAME mass — is the win M3-5
		// looked for and did not find.
		if res.Messages >= prevMessages {
			t.Errorf("Tolerance %g shipped %d messages, not fewer than the tighter row's %d",
				w.tol, res.Messages, prevMessages)
		}
		if mass >= prevMass {
			t.Errorf("Tolerance %g reached mass %.12f without paying for it (tighter row: %.12f)",
				w.tol, mass, prevMass)
		}
		prevMessages, prevMass = res.Messages, mass
	}
}

// Mass conservation across a partition boundary.
//
// This is the invariant Delta-Push's retention rule existed to protect, and it
// outlives the mechanism: boundary residue below Tolerance is dropped in full
// rather than absorbed, because the vertex it belongs to lives in another
// fragment and there is nowhere local to put it. That is the one place this
// algorithm loses mass faster than a single-partition run, and it is unbounded
// by push's own Tolerance*d/(1-d) argument — push's doc comment says so
// explicitly. So it is measured rather than assumed.
func TestPartitioningCostsBoundedMass(t *testing.T) {
	pr := PageRank{}

	split := runBoundaryVolume(t, pr, boundaryVolumeFragments(), []pie.PartitionID{1, 2})

	// The same graph in one partition: no boundary, so no boundary cutoff.
	var all []uint64
	for v := uint64(1); v <= bvVertices; v++ {
		all = append(all, v)
	}
	whole := runBoundaryVolume(t, pr, []pie.FragmentView{
		crossPartitionFragment(1, boundaryVolumeGraph(), all, 2, nil),
	}, []pie.PartitionID{1})

	if whole.Messages != 0 {
		t.Fatalf("the single-partition run shipped %d messages; it has no boundary", whole.Messages)
	}

	sm, wm := totalMass(split.Values), totalMass(whole.Values)
	t.Logf("total mass: two partitions %.12f, one partition %.12f, boundary cost %.3e", sm, wm, wm-sm)

	if len(split.Values) != len(whole.Values) {
		t.Fatalf("two partitions produced %d ranks, one produced %d", len(split.Values), len(whole.Values))
	}
	// N*tol*d/(1-d) over 62 vertices at tol=1e-6 is ~3.5e-4. The boundary
	// cutoff is a different shape and has no proven bound, so this asserts an
	// order of magnitude above the measured cost rather than a derived one.
	const bound = 3e-3
	if diff := wm - sm; diff > bound || diff < -bound {
		t.Errorf("partitioning moved %.3e of mass (one partition %.12f, two %.12f), bound %.1e; "+
			"boundary residue is being dropped faster than the cutoff accounts for", diff, wm, sm, bound)
	}
	for v, want := range whole.Values {
		if got := split.Values[v]; got-want > bound || want-got > bound {
			t.Errorf("vertex %d: two partitions %.12f, one %.12f", v, got, want)
		}
	}
}

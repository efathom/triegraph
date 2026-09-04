package algo

import (
	"context"
	"math"
	"testing"

	"triegraph/internal/pie"
)

// powerIteration is the REFERENCE: a dense, deliberately slow power iteration
// written straight from the PageRank definition
//
//	r(v) = (1-d)/N + d * sum over u -> v of r(u)/outdeg(u)
//
// under the same self-loop treatment of dangling nodes the implementation uses
// (internal/analytics/fora.go: "deg := max(deg,1), a dangling walk stays in
// place"). It is written independently of pagerank.go — different data
// structures, different iteration scheme (synchronous Jacobi over a dense
// vertex list, not accumulative residue push) — so the two can only agree by
// both being right.
//
// It is intentionally not clever: no convergence test, no sparsity, no
// early exit. Errors shrink by a factor of d each iteration, so `iters` in the
// hundreds puts it at machine precision and there is nothing left to get wrong.
//
// If this and PageRank disagree, that is the test working. Fix pagerank.go.
func powerIteration(out map[uint64][]uint64, verts []uint64, d float64, iters int) map[uint64]float64 {
	n := float64(len(verts))
	rank := make(map[uint64]float64, len(verts))
	for _, v := range verts {
		rank[v] = 1 / n // any distribution summing to 1 converges to the same fixpoint
	}
	for i := 0; i < iters; i++ {
		next := make(map[uint64]float64, len(verts))
		for _, v := range verts {
			next[v] = (1 - d) / n
		}
		for _, v := range verts {
			deg := len(out[v])
			if deg == 0 {
				// Self-loop convention: a dangling vertex's damped mass stays
				// with it. Redistributing it uniformly, or dropping it, are
				// the two other conventions and both give different answers.
				next[v] += d * rank[v]
				continue
			}
			share := d * rank[v] / float64(deg)
			for _, w := range out[v] {
				next[w] += share
			}
		}
		rank = next
	}
	return rank
}

// prGraph is the shared fixture: five vertices, one cycle (1 -> 2 -> 3 -> 1),
// one source with no in-edges (4), and one isolated dangling vertex (5).
//
// Vertex 5 is the load-bearing part. It has no in-edges and no out-edges, so
// under the self-loop convention r(5) = (1-d)/N + d*r(5), i.e. exactly 1/N =
// 0.2 — versus (1-d)/N = 0.03 if its mass were simply dropped. That is a 6.6x
// gap, not a rounding difference, so every comparison against the reference
// also pins the dangling convention.
var (
	prGraph = map[uint64][]uint64{1: {2, 3}, 2: {3}, 3: {1}, 4: {1}, 5: {}}
	prVerts = []uint64{1, 2, 3, 4, 5}
)

func TestPageRankMatchesPowerIteration(t *testing.T) {
	pr := PageRank{Damping: 0.85, Tolerance: 1e-10}
	frag := memFragment(1, prGraph, prVerts)
	res := runPageRank(t, pr, []pie.FragmentView{frag}, []pie.PartitionID{1})

	want := powerIteration(prGraph, prVerts, 0.85, 500)
	assertRanksClose(t, res.Values, want, 1e-6)
}

// REGRESSION: the (1-d)/N base needs the GLOBAL vertex count, which no single
// fragment knows — that is the entire reason pie.Algorithm carries the A type
// parameter. Here the same graph is split 2|3 across two partitions. An
// implementation that used its own fragment's count would use N=2 on one side
// and N=3 on the other; the base would be 0.075 and 0.05 instead of 0.03, and
// the ranks would neither match the reference nor sum to 1.
//
// It also pins that the answer does not depend on partition count: it is
// compared against exactly the same reference vector as the single-partition
// test above.
func TestPageRankUsesTheGlobalVertexCountAcrossPartitions(t *testing.T) {
	pr := PageRank{Damping: 0.85, Tolerance: 1e-10}
	frags := []pie.FragmentView{
		crossPartitionFragment(1, prGraph, []uint64{1, 2}, 2, []uint64{3, 4, 5}),
		crossPartitionFragment(2, prGraph, []uint64{3, 4, 5}, 1, []uint64{1, 2}),
	}
	res := runPageRank(t, pr, frags, []pie.PartitionID{1, 2})

	want := powerIteration(prGraph, prVerts, 0.85, 500)
	assertRanksClose(t, res.Values, want, 1e-6)
	if res.Messages == 0 {
		t.Error("Messages = 0; this split has boundary edges in both directions, " +
			"so residue must have crossed")
	}
}

// Ranks must sum to 1. The self-loop convention for dangling nodes is what
// preserves this without a per-superstep global mass redistribution.
func TestPageRankRanksSumToOne(t *testing.T) {
	pr := PageRank{Damping: 0.85, Tolerance: 1e-10}
	frag := memFragment(1, prGraph, prVerts)
	res := runPageRank(t, pr, []pie.FragmentView{frag}, []pie.PartitionID{1})

	var sum float64
	for _, r := range res.Values {
		sum += r
	}
	if math.Abs(sum-1) > 1e-7 {
		t.Fatalf("ranks sum to %.12f, want 1: dangling vertex 5's mass is being "+
			"lost or over-counted", sum)
	}
}

// REGRESSION: the dangling-node convention, isolated to its smallest possible
// fixture. Graph 1 -> 2 with 2 dangling, N=2, d=0.85: the exact answer is
// r(1) = 0.075, r(2) = 0.925.
//
// Mutation this catches: dropping a dangling vertex's damped mass (the "just
// don't push anything when outdeg == 0" bug) gives r(2) = 0.13875 and a rank
// vector summing to 0.21375 -- 0.786 away from the expected r(2) = 0.925.
// Mutation it also catches: redistributing the dangling mass uniformly over
// all N vertices, which gives r(1) = 0.350877 and r(2) = 0.649123 -- each
// 0.276 away from its expected value, not the drop mutation's 0.786. Both
// gaps clear the 1e-6 band by a wide margin.
func TestPageRankDanglingVertexKeepsItsMass(t *testing.T) {
	out := map[uint64][]uint64{1: {2}, 2: {}}
	verts := []uint64{1, 2}
	pr := PageRank{Damping: 0.85, Tolerance: 1e-12}
	res := runPageRank(t, pr, []pie.FragmentView{memFragment(1, out, verts)},
		[]pie.PartitionID{1})

	for v, want := range map[uint64]float64{1: 0.075, 2: 0.925} {
		got, ok := res.Values[v]
		if !ok {
			t.Fatalf("vertex %d is absent from the result", v)
		}
		if math.Abs(got-want) > 1e-6 {
			t.Errorf("rank(%d) = %.9f, want %.9f", v, got, want)
		}
	}
}

// REGRESSION: local propagation must run to a FIXPOINT before IncEval reports
// converged, not one push pass per superstep. This is the defect that was
// written twice already on this project (MaxID.spread, wcc.propagate).
//
// The chain 1 -> 2 -> 3 -> 4 -> 5 lives entirely inside one partition, so no
// boundary message ever exists to drive a further superstep, and residue
// cannot be carried across supersteps either (State[float64] has exactly one
// map, and it holds ranks). A single-pass implementation therefore loses every
// residue after the first hop: r(5) would come out at its base 0.03 instead of
// the true 0.74172625, and r(4) at 0.0555 instead of 0.09559875.
func TestPageRankConvergesLocalChainInOnePartition(t *testing.T) {
	out := map[uint64][]uint64{1: {2}, 2: {3}, 3: {4}, 4: {5}, 5: {}}
	verts := []uint64{1, 2, 3, 4, 5}
	pr := PageRank{Damping: 0.85, Tolerance: 1e-12}
	res := runPageRank(t, pr, []pie.FragmentView{memFragment(1, out, verts)},
		[]pie.PartitionID{1})

	want := powerIteration(out, verts, 0.85, 500)
	assertRanksClose(t, res.Values, want, 1e-6)
	// Spelled out so the failure message names the actual gap, not just "close".
	if got := res.Values[5]; math.Abs(got-0.74172625) > 1e-6 {
		t.Errorf("rank(5) = %.9f, want ~0.74172625; 0.03 means only one push pass ran", got)
	}
}

// REGRESSION: at most ONE boundary message per (destination, vertex), carrying
// the combined residue — not one per local pass.
//
// Owned {1,2} form a cycle 1 -> 2 -> 1, so the local fixpoint loop runs many
// passes (tolerance 1e-12 measures out to 51), and vertex 2 also points at
// foreign vertex 10, so every one of those passes produces residue destined
// for 10. An implementation that emitted per pass would return ~51 messages
// here instead of 1, inflating Result.Messages non-deterministically with map
// iteration order. The value check additionally catches the opposite mutation
// — emitting only the FIRST pass's share and discarding the rest — because
// the combined residue is strictly larger than that first share.
func TestPageRankEmitsOneCombinedBoundaryMessagePerVertex(t *testing.T) {
	const other = pie.PartitionID(7)
	frag := crossPartitionFragment(1,
		map[uint64][]uint64{1: {2}, 2: {1, 10}}, []uint64{1, 2},
		other, []uint64{10})

	pr := PageRank{Damping: 0.85, Tolerance: 1e-12}
	st, agg := pr.PEval(context.Background(), frag)
	if agg.Vertices != 2 {
		t.Fatalf("PEval reported %d vertices, want 2 (what this fragment owns)", agg.Vertices)
	}
	// Global count 3: vertices 1 and 2 here, vertex 10 on partition 7.
	st, _, _ = pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 3})

	if len(st.Out) != 1 {
		t.Fatalf("emitted %d boundary messages, want exactly 1: the local fixpoint "+
			"must combine every pass's residue for (partition 7, vertex 10) into "+
			"a single message", len(st.Out))
	}
	m := st.Out[0]
	if m.Dst != other || m.Vertex != 10 {
		t.Fatalf("message %+v, want Dst=%d Vertex=10", m, other)
	}
	// One pass alone would send d * base / outdeg(2) = 0.85 * 0.05 / 2 =
	// 0.02125; the converged total is 0.0615..., i.e. 2.9x that. The
	// comparison is made with a 1.5x margin rather than against the constant
	// itself, because Go folds `0.85 * (0.15 / 3) / 2` at compile time with
	// exact arithmetic (giving 0.02125000000000000153) while the
	// implementation evaluates `1 - p.damping()` at run time (giving
	// 0.021250000000000005, one ULP above the folded constant, because
	// `1 - 0.85` computed at run time is 0.15000000000000002, not the exact
	// 0.15 the compile-time fold uses) — so a bare `<=` against the folded
	// constant lands on the wrong side of that single ULP. Checked: this
	// guard really does fail under the "keep only the first pass's share"
	// mutation (0.021250000000000005 vs a 0.031875 threshold), whereas the
	// exact comparison it replaced passed under it.
	firstPassOnly := 0.85 * (0.15 / 3) / 2
	if m.Value < 1.5*firstPassOnly {
		t.Errorf("boundary residue = %.18f, want at least 1.5x the first pass's "+
			"%.18f; later passes' residue is being discarded", m.Value, firstPassOnly)
	}
}

// REGRESSION: Combine must be associative — the runtime folds fragments in
// whatever order they appear, so a non-associative fold gives answers that
// depend on partition count.
//
// Mutation this catches: folding MaxDelta by averaging (a plausible "mean
// change" reading of the field) instead of by max. On this fixture the left
// fold gives MaxDelta 0.6 and the right fold 0.5.
//
// A "max over only the first two elements" mutation is NOT caught here: on
// this exact fixture both fold orders land on {Vertices: 12, MaxDelta: 0.9},
// so left == right anyway. That mutation is instead killed by
// TestPRAggCombineSumsVerticesAndMaxesDelta, which checks Combine's folded
// value directly rather than comparing two fold orders against each other.
func TestPRAggCombineIsAssociative(t *testing.T) {
	a := []PRAgg{{Vertices: 3, MaxDelta: 0.5}, {Vertices: 2, MaxDelta: 0.1}, {Vertices: 7, MaxDelta: 0.9}}
	left := PageRank{}.Combine([]PRAgg{PageRank{}.Combine(a[:2]), a[2]})
	right := PageRank{}.Combine([]PRAgg{a[0], PageRank{}.Combine(a[1:])})
	if left != right {
		t.Errorf("Combine is not associative: %+v vs %+v", left, right)
	}
}

// Pins Combine's semantics, which associativity alone does not: "Vertices =
// max" and "MaxDelta = first" are both perfectly associative and both wrong.
// Vertices must SUM (3+2+7 = 12) and MaxDelta must MAX (0.9).
func TestPRAggCombineSumsVerticesAndMaxesDelta(t *testing.T) {
	got := PageRank{}.Combine([]PRAgg{
		{Vertices: 3, MaxDelta: 0.5}, {Vertices: 2, MaxDelta: 0.1}, {Vertices: 7, MaxDelta: 0.9},
	})
	if want := (PRAgg{Vertices: 12, MaxDelta: 0.9}); got != want {
		t.Errorf("Combine = %+v, want %+v", got, want)
	}
	// The empty fold is the identity, which the runtime relies on when a run
	// has no fragments.
	if got := (PageRank{}.Combine(nil)); got != (PRAgg{}) {
		t.Errorf("Combine(nil) = %+v, want the zero aggregate", got)
	}
}

// PEval cannot compute anything: (1-d)/N needs N, and a fragment knows only
// its own count. It must report that count and NOTHING else.
//
// REGRESSION: an implementation that seeded ranks in PEval could only seed
// them from its own local count, which is the bug
// TestPageRankUsesTheGlobalVertexCountAcrossPartitions exists to catch — this
// pins it at the source. It also pins the nil-Value marker that IncEval uses
// to tell "not yet initialised" from "initialised and holding rank 0".
func TestPageRankPEvalOnlyCountsVertices(t *testing.T) {
	frag := memFragment(1, prGraph, prVerts)
	st, agg := PageRank{}.PEval(context.Background(), frag)
	if agg.Vertices != 5 {
		t.Errorf("Vertices = %d, want 5", agg.Vertices)
	}
	if agg.MaxDelta != 0 {
		t.Errorf("MaxDelta = %v, want 0: PEval changes no ranks", agg.MaxDelta)
	}
	if st.Value != nil {
		t.Errorf("PEval produced ranks %v; it cannot, (1-d)/N is unknown to it, and a "+
			"non-nil Value would make IncEval skip initialisation entirely", st.Value)
	}
	if len(st.Out) != 0 {
		t.Errorf("PEval emitted %d messages, want 0", len(st.Out))
	}
}

// REGRESSION: IncEval must keep reporting this fragment's vertex count in its
// aggregate. The runtime re-folds `locals` at EVERY superstep (see
// Runtime.Run), so an IncEval returning PRAgg{MaxDelta: ...} alone collapses
// the global count to 0 from superstep 1 onward. Today's initialisation only
// reads it at superstep 0 so nothing observable breaks, which is exactly why
// it needs a direct assertion rather than an end-to-end one.
func TestPageRankIncEvalKeepsReportingItsVertexCount(t *testing.T) {
	frag := memFragment(1, prGraph, prVerts)
	pr := PageRank{Tolerance: 1e-12}
	st, _ := pr.PEval(context.Background(), frag)

	st, agg, _ := pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 5})
	if agg.Vertices != 5 {
		t.Fatalf("first IncEval reported %d vertices, want 5", agg.Vertices)
	}
	if agg.MaxDelta <= 0 {
		t.Errorf("MaxDelta = %v after the seeding superstep, want > 0", agg.MaxDelta)
	}

	_, agg2, done := pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 5})
	if agg2.Vertices != 5 {
		t.Errorf("second IncEval reported %d vertices, want 5; the global count would "+
			"collapse to 0 at the next fold", agg2.Vertices)
	}
	if !done {
		t.Error("a superstep with no messages and no residue must report converged")
	}
}

// REGRESSION: a superstep that receives nothing must leave the accumulated
// ranks alone. Mutation this catches: rebuilding st.Value (or re-seeding the
// (1-d)/N residue) on every IncEval rather than only on the first, which
// restarts the iteration forever and never converges to the right vector.
func TestPageRankPreservesRanksAcrossAnEmptySuperstep(t *testing.T) {
	frag := memFragment(1, prGraph, prVerts)
	pr := PageRank{Damping: 0.85, Tolerance: 1e-12}
	st, _ := pr.PEval(context.Background(), frag)
	st, _, _ = pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 5})

	before := make(map[uint64]float64, len(st.Value))
	for v, r := range st.Value {
		before[v] = r
	}
	if len(before) != 5 {
		t.Fatalf("first IncEval recorded %d ranks, want 5", len(before))
	}

	st, agg, done := pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 5})
	if !done || agg.MaxDelta != 0 {
		t.Errorf("empty superstep reported done=%v MaxDelta=%v, want true and 0", done, agg.MaxDelta)
	}
	for v, want := range before {
		if got := st.Value[v]; got != want {
			t.Errorf("rank(%d) changed from %.12f to %.12f across an empty superstep", v, want, got)
		}
	}
}

// The documented defaults are 0.85 and 1e-6, and the superstep cap stays the
// runtime's: PageRank carries no iteration cap of its own, so a zero-valued
// Options here uses pie's own default of 100.
func TestPageRankDefaultsMatchTheDocumentedKnobs(t *testing.T) {
	frag := memFragment(1, prGraph, prVerts)
	x := pie.NewInProc[float64]([]pie.PartitionID{1})
	res, err := pie.NewRuntime[float64, PRAgg](pie.Options{}).Run(
		context.Background(), PageRank{}, []pie.FragmentView{frag}, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	// 1e-6 tolerance leaves at most N*tol*d/(1-d) ~ 3e-5 of mass unpropagated,
	// so compare against the reference at that scale rather than at 1e-6.
	want := powerIteration(prGraph, prVerts, 0.85, 500)
	assertRanksClose(t, res.Values, want, 1e-4)
	// rank(1) is the damping-sensitive coordinate on this fixture: it is
	// 0.309553 at d=0.85 and 0.276923 at d=0.5 (both checked against the
	// reference), a gap of 0.033 that this 1e-3 band cannot absorb. rank(5)
	// would NOT do — it is 1/N = 0.2 for every value of d, so a wrong default
	// damping is invisible there.
	if got := res.Values[1]; math.Abs(got-0.309553) > 1e-3 {
		t.Errorf("rank(1) = %.9f under PageRank{}, want ~0.309553 (d=0.85)", got)
	}
}

// REGRESSION: Assemble must copy a rank of 0 rather than treat it as an absent
// entry. No fixture here produces one — every owned vertex gets the (1-d)/N
// base — so this drives Assemble directly, which is the only way to reach the
// case at all. Mutation it catches: `if r == 0 { continue }` in Assemble's
// copy loop, the zero-value-as-absent reading pie.Algorithm warns about.
func TestPageRankAssemblePreservesAZeroRank(t *testing.T) {
	got := PageRank{}.Assemble([]pie.State[float64]{
		{Value: map[uint64]float64{1: 0, 2: 0.5}},
		{Value: map[uint64]float64{3: 0}},
	})
	for _, v := range []uint64{1, 2, 3} {
		if _, ok := got[v]; !ok {
			t.Errorf("vertex %d is missing; a rank of 0 is data, not absence", v)
		}
	}
	if got[2] != 0.5 {
		t.Errorf("rank(2) = %v, want 0.5", got[2])
	}
}

// REGRESSION: "converged" means the largest rank change is below Tolerance,
// not that it is exactly zero, and a sub-tolerance residue must still be added
// to the rank rather than discarded.
//
// Vertex 1 is dangling and alone, so after the seeding superstep it has
// settled; a hand-delivered residue of 1e-9 against a Tolerance of 1e-6 is
// then the only thing that moves. Mutations this catches: reporting done as
// `maxDelta <= 0` (which makes this superstep report not-converged and burns
// supersteps against MaxSupersteps for no accuracy gain), and skipping a
// sub-tolerance residue before adding it to the rank instead of after, which
// leaks mass and pulls the vector below a sum of 1.
func TestPageRankConvergesAtToleranceNotAtZero(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {}}, []uint64{1})
	pr := PageRank{Damping: 0.85, Tolerance: 1e-6}
	st, _ := pr.PEval(context.Background(), frag)
	// The seeding superstep moves the rank from 0 to ~1, so it reports
	// not-converged; the next one, with nothing to do, settles it.
	st, _, _ = pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 1})
	st, _, done := pr.IncEval(context.Background(), frag, st, nil, PRAgg{Vertices: 1})
	if !done {
		t.Fatal("a lone dangling vertex must settle once its residue is spent")
	}
	before := st.Value[1]

	msgs := []pie.Msg[float64]{{Vertex: 1, Value: 1e-9}}
	st, agg, done := pr.IncEval(context.Background(), frag, st, msgs, PRAgg{Vertices: 1})
	if !done {
		t.Errorf("a rank change of %g against Tolerance 1e-6 must report converged; "+
			"requiring exactly zero change spins until the residue underflows", agg.MaxDelta)
	}
	if delta := st.Value[1] - before; delta < 5e-10 {
		t.Errorf("rank moved by %g, want ~1e-9: a sub-tolerance residue must be "+
			"absorbed into the rank, only its onward push skipped", delta)
	}
}

// A run over a graph with no vertices must not divide by N=0 and produce NaN.
func TestPageRankHandlesAnEmptyGraph(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{}, nil)
	res := runPageRank(t, PageRank{}, []pie.FragmentView{frag}, []pie.PartitionID{1})
	if len(res.Values) != 0 {
		t.Errorf("Values = %v, want empty", res.Values)
	}
}

// runPageRank drives the real pie.Runtime, so the aggregate really is folded
// through Combine at every barrier — the thing under test — rather than being
// hand-fed by the harness.
func runPageRank(t *testing.T, pr PageRank, frags []pie.FragmentView, pids []pie.PartitionID) pie.Result[float64] {
	t.Helper()
	x := pie.NewInProc[float64](pids)
	r := pie.NewRuntime[float64, PRAgg](pie.Options{MaxSupersteps: 1000})
	res, err := r.Run(context.Background(), pr, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func assertRanksClose(t *testing.T, got, want map[uint64]float64, tol float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d ranks, want %d (%v vs %v)", len(got), len(want), got, want)
	}
	for v, w := range want {
		g, ok := got[v]
		if !ok {
			t.Errorf("vertex %d is absent from the result", v)
			continue
		}
		if math.IsNaN(g) || math.Abs(g-w) > tol {
			t.Errorf("rank(%d) = %.12f, reference says %.12f (diff %.3g > %.3g)",
				v, g, w, math.Abs(g-w), tol)
		}
	}
}

package algo

import (
	"context"
	"testing"

	"triegraph/internal/analytics"
	"triegraph/internal/pie"
)

// Two disjoint components must get distinct labels, and every vertex in a
// component must agree.
func TestWCCLabelsDisjointComponents(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {}, 5: {6}, 6: {}},
		[]uint64{1, 2, 5, 6})
	st, _ := WCC{}.PEval(context.Background(), frag)
	st = runToFixpoint(t, frag, st)

	if st.Value[1] != st.Value[2] {
		t.Errorf("1 and 2 are connected but got labels %d and %d", st.Value[1], st.Value[2])
	}
	if st.Value[5] != st.Value[6] {
		t.Errorf("5 and 6 are connected but got labels %d and %d", st.Value[5], st.Value[6])
	}
	if st.Value[1] == st.Value[5] {
		t.Error("disjoint components got the same label")
	}
}

// REGRESSION: edges are UNDIRECTED for weak connectivity. With out-edges only,
// vertex 2 never learns about vertex 1 and the components split.
func TestWCCTreatsEdgesAsUndirected(t *testing.T) {
	// 1 -> 2 only. Weakly connected: both share a component.
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {}}, []uint64{1, 2})
	st, _ := WCC{}.PEval(context.Background(), frag)
	st = runToFixpoint(t, frag, st)
	if st.Value[1] != st.Value[2] {
		t.Fatalf("1 and 2 got labels %d and %d; a directed edge still makes them "+
			"weakly connected, so InNeighbors must be consulted", st.Value[1], st.Value[2])
	}
}

// REGRESSION: labels are vertex ids, which exceed 2^53. This test fails if the
// value type is ever narrowed to float64.
func TestWCCKeepsLargeVertexIdsExact(t *testing.T) {
	const big = uint64(17437937757178560392)
	frag := memFragment(1, map[uint64][]uint64{big: {big - 1}, big - 1: {}},
		[]uint64{big, big - 1})
	st, _ := WCC{}.PEval(context.Background(), frag)
	st = runToFixpoint(t, frag, st)
	if st.Value[big] != st.Value[big-1] {
		t.Fatal("connected vertices disagree")
	}
	if got := st.Value[big]; got != big-1 && got != big {
		t.Fatalf("label %d is neither vertex id; a float64 round trip would do this", got)
	}
}

// REGRESSION: a chain longer than one hop, entirely inside a single partition,
// must fully converge without relying on boundary messages to drive further
// supersteps — there are none, since nothing here crosses a partition. An
// implementation that propagates only one hop per call (instead of iterating
// local propagation to a fixpoint, the way MaxID's spread does) reports
// "converged" after PEval's single pass, with vertex 3 stuck one hop short of
// the true component label.
func TestWCCConvergesLocalChainInOnePartition(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {3}, 3: {}}, []uint64{1, 2, 3})
	st, _ := WCC{}.PEval(context.Background(), frag)
	st = runToFixpoint(t, frag, st)
	if st.Value[1] != st.Value[2] || st.Value[2] != st.Value[3] {
		t.Fatalf("chain 1-2-3 in one partition must share a label, got %d %d %d",
			st.Value[1], st.Value[2], st.Value[3])
	}
	if st.Value[1] != 1 {
		t.Errorf("component label = %d, want 1 (the smallest id)", st.Value[1])
	}
}

// memFragment builds a single-partition pie.FragmentView over
// analytics.NewMapGraph: vertices lists every vertex this partition owns, and
// out is the (directed) adjacency map WCC must traverse in both directions.
func memFragment(pid pie.PartitionID, out map[uint64][]uint64, vertices []uint64) pie.FragmentView {
	owns := make(map[uint64]bool, len(vertices))
	for _, v := range vertices {
		owns[v] = true
	}
	return &testFragment{
		pid:   pid,
		graph: analytics.NewMapGraph(out),
		owns:  owns,
	}
}

type testFragment struct {
	pid   pie.PartitionID
	graph analytics.MapGraph
	owns  map[uint64]bool
}

func (f *testFragment) Partition() pie.PartitionID { return f.pid }
func (f *testFragment) Owns(v uint64) bool         { return f.owns[v] }

// OwnerOf never resolves anything: this fixture is single-partition, so every
// vertex a test graph mentions is owned locally and OwnerOf is never actually
// consulted by a correct implementation.
func (f *testFragment) OwnerOf(v uint64) (pie.PartitionID, bool) { return 0, false }

func (f *testFragment) Vertices(yield func(v uint64) bool) {
	for v := range f.owns {
		if !yield(v) {
			return
		}
	}
}

func (f *testFragment) Graph() analytics.GraphView { return f.graph }
func (f *testFragment) Err() error                 { return nil }

// runToFixpoint drives IncEval with the fragment's own Out (its prior
// superstep's messages) until it reports converged, or fails the test if a
// 20-superstep cap trips first — a real non-convergent algorithm should never
// pass silently.
func runToFixpoint(t *testing.T, frag pie.FragmentView, st pie.State[uint64]) pie.State[uint64] {
	t.Helper()
	var global struct{}
	msgs := st.Out
	for i := 0; i < 20; i++ {
		var done bool
		st, global, done = WCC{}.IncEval(context.Background(), frag, st, msgs, global)
		if done {
			return st
		}
		msgs = st.Out
	}
	t.Fatalf("WCC did not converge within 20 supersteps")
	return st
}

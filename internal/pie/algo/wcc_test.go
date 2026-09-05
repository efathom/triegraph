package algo

import (
	"context"
	"fmt"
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
//
// The edge deliberately runs 2 -> 1 (the LARGER id points at the smaller),
// not 1 -> 2. With 1 -> 2, forward-only (out-edges-only) propagation already
// delivers the minimum label to vertex 2 for free — vertex 1 IS the source
// of that edge, so the bug this test claims to catch would go undetected.
// With 2 -> 1, forward-only propagation can only push label 2 out along
// Out(2)={1}, which never lowers vertex 1 (already smaller); delivering
// vertex 1's label back to vertex 2 requires walking the edge in reverse,
// i.e. consulting InNeighbors. Weakly connected: both must still share a
// component.
func TestWCCTreatsEdgesAsUndirected(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{2: {1}, 1: {}}, []uint64{1, 2})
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

// REGRESSION: propagate's boundary-message branch (the OwnerOf(w) resolves
// path) must fire for a foreign neighbour reached via EITHER direction, not
// just one. memFragment's OwnerOf always misses, so no test built on it ever
// exercises that branch with a real cross-partition neighbour — a bug that
// dropped boundary messages in one direction would pass every other WCC test
// in this file undetected. Vertex 1 (owned) has an out-edge to foreign
// vertex 10, and foreign vertex 20 has an out-edge INTO owned vertex 2 (so
// 20 reaches vertex 2 only via InNeighbors). A correct implementation emits
// one message for each.
func TestWCCEmitsBoundaryMessagesInBothEdgeDirections(t *testing.T) {
	const other = pie.PartitionID(7)
	frag := crossPartitionFragment(1,
		map[uint64][]uint64{1: {10}, 20: {2}}, []uint64{1, 2},
		other, []uint64{10, 20})

	st, _ := WCC{}.PEval(context.Background(), frag)

	got := map[uint64]uint64{} // vertex -> value, for messages to `other`
	for _, m := range st.Out {
		if m.Dst != other {
			t.Errorf("message %+v addressed to partition %d, want %d", m, m.Dst, other)
			continue
		}
		got[m.Vertex] = m.Value
	}

	if val, ok := got[10]; !ok {
		t.Error("no boundary message for vertex 10, reached via an OUT-edge from owned vertex 1; " +
			"OutNeighbors traversal must have been skipped")
	} else if val != 1 {
		t.Errorf("message for vertex 10 carries value %d, want 1 (vertex 1's label)", val)
	}

	if val, ok := got[20]; !ok {
		t.Error("no boundary message for vertex 20, reached via an IN-edge into owned vertex 2 " +
			"(edge 20 -> 2); InNeighbors traversal must have been skipped")
	} else if val != 2 {
		t.Errorf("message for vertex 20 carries value %d, want 2 (vertex 2's label)", val)
	}
}

// REGRESSION: a converged IncEval must not carry a stale Out (see
// TestMaxIDConvergedIncEvalClearsStaleOut): the same State value goes in and
// out, so a prior Out would be resent and double-counted in Result.Messages.
func TestWCCConvergedIncEvalClearsStaleOut(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {}}, []uint64{1})
	st := pie.State[uint64]{
		Value: map[uint64]uint64{1: 1},
		Out:   []pie.Msg[uint64]{{Dst: 2, Vertex: 9, Value: 1}},
	}
	st, _, done := WCC{}.IncEval(context.Background(), frag, st, nil, struct{}{})
	if !done {
		t.Fatal("IncEval with nothing to do must report converged")
	}
	if len(st.Out) != 0 {
		t.Fatalf("converged IncEval returned %d stale messages, want 0", len(st.Out))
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
	pid     pie.PartitionID
	graph   analytics.MapGraph
	owns    map[uint64]bool
	ownerOf map[uint64]pie.PartitionID // populated only by crossPartitionFragment
	// err is sticky first-error-wins, mirroring prod storeFragment: an
	// OwnerOf miss is a dropped boundary edge that would otherwise converge
	// to a partition-local answer looking like a clean fixpoint, so it is
	// recorded here and surfaced through Err() instead of swallowed.
	err error
}

func (f *testFragment) Partition() pie.PartitionID { return f.pid }
func (f *testFragment) Owns(v uint64) bool         { return f.owns[v] }

// OwnerOf resolves only vertices crossPartitionFragment registered as
// belonging to another partition. Any other miss is RECORDED as a sticky
// error (mirroring storeFragment first-error-wins) rather than returned as a
// silent (0, false): memFragment single-partition fixtures never miss under
// a correct implementation, so Err stays nil there.
func (f *testFragment) OwnerOf(v uint64) (pie.PartitionID, bool) {
	p, ok := f.ownerOf[v]
	if !ok {
		if f.err == nil {
			f.err = fmt.Errorf("test: cannot resolve owner of %d", v)
		}
		return 0, false
	}
	return p, ok
}

func (f *testFragment) Vertices(yield func(v uint64) bool) {
	for v := range f.owns {
		if !yield(v) {
			return
		}
	}
}

func (f *testFragment) Graph() analytics.GraphView { return f.graph }

// Err returns the sticky OwnerOf miss, mirroring storeFragment.Err: the
// runToFixpoint helpers below fail on it so a dropped boundary never passes
// as converged.
func (f *testFragment) Err() error { return f.err }

// crossPartitionFragment builds a two-partition pie.FragmentView: vertices
// lists what this fragment owns, out is the full adjacency map (edges may
// reach vertices this fragment does not own), and foreign names the vertices
// that a real other partition (other) holds. Unlike memFragment (whose
// OwnerOf always misses), OwnerOf here genuinely resolves foreign vertices —
// needed to exercise propagate's boundary-message branch at all.
func crossPartitionFragment(pid pie.PartitionID, out map[uint64][]uint64, vertices []uint64,
	other pie.PartitionID, foreign []uint64) pie.FragmentView {
	owns := make(map[uint64]bool, len(vertices))
	for _, v := range vertices {
		owns[v] = true
	}
	ownerOf := make(map[uint64]pie.PartitionID, len(foreign))
	for _, v := range foreign {
		ownerOf[v] = other
	}
	return &testFragment{
		pid:     pid,
		graph:   analytics.NewMapGraph(out),
		owns:    owns,
		ownerOf: ownerOf,
	}
}

// runToFixpoint drives IncEval with the fragment's own Out (its prior
// superstep's messages) until it reports converged, or fails the test if a
// 20-superstep cap trips first — a real non-convergent algorithm should never
// pass silently.
func runToFixpoint(t *testing.T, frag pie.FragmentView, st pie.State[uint64]) pie.State[uint64] {
	t.Helper()
	var global struct{}
	msgs := st.Out
	// A recorded OwnerOf miss aborts the helper: without this a dropped
	// boundary edge converges to a partition-local answer that looks clean.
	if err := frag.Err(); err != nil {
		t.Fatalf("fragment recorded an error before IncEval: %v", err)
	}
	for i := 0; i < 20; i++ {
		var done bool
		st, global, done = WCC{}.IncEval(context.Background(), frag, st, msgs, global)
		if err := frag.Err(); err != nil {
			t.Fatalf("fragment recorded an error during IncEval: %v", err)
		}
		if done {
			return st
		}
		msgs = st.Out
	}
	t.Fatalf("WCC did not converge within 20 supersteps")
	return st
}

// REGRESSION: an unresolvable boundary owner must be RECORDED on the
// fragment, not swallowed as (0, false) with Err() == nil. A silent miss
// drops the boundary edge and the run converges to a partition-local answer
// that looks like a clean fixpoint — the exact bug prod storeFragment's
// sticky err exists to remove.
func TestWCCUnresolvableBoundaryIsRecorded(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {99}}, []uint64{1})
	st, _ := WCC{}.PEval(context.Background(), frag)
	if frag.Err() == nil {
		t.Fatal("PEval over a foreign neighbour with no owner recorded no error; the miss was swallowed")
	}
	_ = st
}

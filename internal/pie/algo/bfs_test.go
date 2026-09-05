package algo

import (
	"context"
	"math"
	"testing"

	"triegraph/internal/pie"
)

func TestBFSComputesHopDistances(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {3}, 3: {}}, []uint64{1, 2, 3})
	st, _ := BFS{Source: 1}.PEval(context.Background(), frag)
	st = runToFixpointBFS(t, frag, st)
	for v, want := range map[uint64]uint64{1: 0, 2: 1, 3: 2} {
		if got, ok := st.Value[v]; !ok || got != want {
			t.Errorf("distance to %d = %d (present %v), want %d", v, got, ok, want)
		}
	}
}

// REGRESSION: the source's distance is 0, which is legitimate data. An
// implementation that treats a missing map entry's zero value as "unvisited"
// re-relaxes the source forever, or never records it at all.
func TestBFSSourceDistanceIsZeroAndStable(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {1}}, []uint64{1, 2})
	st, _ := BFS{Source: 1}.PEval(context.Background(), frag)
	st = runToFixpointBFS(t, frag, st)
	got, ok := st.Value[1]
	if !ok {
		t.Fatal("the source has no recorded distance; a zero-value check would do this")
	}
	if got != 0 {
		t.Fatalf("source distance = %d, want 0", got)
	}
}

// Unreachable vertices must be ABSENT, not zero — zero is the source's own
// distance and cannot double as "no path".
func TestBFSLeavesUnreachableVerticesAbsent(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {}, 9: {}}, []uint64{1, 2, 9})
	st, _ := BFS{Source: 1}.PEval(context.Background(), frag)
	st = runToFixpointBFS(t, frag, st)
	if d, ok := st.Value[9]; ok {
		t.Errorf("unreachable vertex 9 has distance %d; it must be absent", d)
	}
}

// REGRESSION: BFS must follow OUT-edges only. Edges run 2 -> 1 (larger id
// points at the smaller, the reverse of WCC's undirected fixture). If BFS also
// consulted InNeighbors, vertex 1 (the source) would see an inbound edge from
// vertex 2 and vertex 2 would end up reachable via the reverse direction with
// a finite distance; but Out(1) = {} here, so a correctly directed BFS leaves
// vertex 2 unreachable.
func TestBFSFollowsOutEdgesOnly(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {}, 2: {1}}, []uint64{1, 2})
	st, _ := BFS{Source: 1}.PEval(context.Background(), frag)
	st = runToFixpointBFS(t, frag, st)
	if d, ok := st.Value[2]; ok {
		t.Errorf("vertex 2 has distance %d via an in-edge; BFS must ignore InNeighbors "+
			"and leave it unreachable", d)
	}
}

// REGRESSION: a chain longer than one hop, entirely inside a single
// partition, must fully converge in PEval without relying on boundary
// messages to drive further supersteps — there are none, since nothing here
// crosses a partition. An implementation that relaxes only one hop per call
// (instead of iterating local relaxation to a fixpoint) would report
// "converged" after PEval's single pass, with vertex 4 stuck short of its
// true distance.
func TestBFSConvergesLocalChainInOnePartition(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {3}, 3: {4}, 4: {}},
		[]uint64{1, 2, 3, 4})
	st, _ := BFS{Source: 1}.PEval(context.Background(), frag)
	// No IncEval driving needed if PEval itself converges the whole chain;
	// still run to fixpoint to also prove IncEval reports done with no msgs.
	st = runToFixpointBFS(t, frag, st)
	want := map[uint64]uint64{1: 0, 2: 1, 3: 2, 4: 3}
	for v, d := range want {
		if got, ok := st.Value[v]; !ok || got != d {
			t.Errorf("distance to %d = %d (present %v), want %d", v, got, ok, d)
		}
	}
}

// REGRESSION: exercises IncEval's OWN presence check directly, bypassing
// PEval/relax entirely. No fixture in this file ever drives IncEval with a
// non-empty msgs slice through the normal PEval->relax path (memFragment is
// single-partition, so relax's boundary map — and thus st.Out — is always
// empty, and IncEval is only ever called afterward with nothing to do). A
// hand-fed message announcing distance 0 for a fragment that hasn't seen the
// vertex yet is exactly the case a bare `if m.Value < st.Value[m.Vertex]`
// read (no ok-form) drops silently: an absent entry and a settled distance-0
// entry both read back as 0, so 0 < 0 is false and the message is discarded.
func TestBFSIncEvalAcceptsZeroDistanceMessage(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{5: {}}, []uint64{5})
	st := pie.State[uint64]{Value: map[uint64]uint64{}}
	msgs := []pie.Msg[uint64]{{Vertex: 5, Value: 0}}
	st, _, _ = BFS{Source: 999}.IncEval(context.Background(), frag, st, msgs, struct{}{})
	if got, ok := st.Value[5]; !ok || got != 0 {
		t.Fatalf("vertex 5 distance = %d (present %v), want 0 present", got, ok)
	}
}

// REGRESSION: a converged IncEval must not carry a stale Out (see
// TestMaxIDConvergedIncEvalClearsStaleOut).
func TestBFSConvergedIncEvalClearsStaleOut(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {}}, []uint64{1})
	st := pie.State[uint64]{
		Value: map[uint64]uint64{1: 0},
		Out:   []pie.Msg[uint64]{{Dst: 2, Vertex: 9, Value: 1}},
	}
	st, _, done := BFS{Source: 1}.IncEval(context.Background(), frag, st, nil, struct{}{})
	if !done {
		t.Fatal("IncEval with nothing to do must report converged")
	}
	if len(st.Out) != 0 {
		t.Fatalf("converged IncEval returned %d stale messages, want 0", len(st.Out))
	}
}

// runToFixpointBFS drives IncEval with the fragment's own Out (its prior
// superstep's messages) until it reports converged, or fails the test if a
// 20-superstep cap trips first.
func runToFixpointBFS(t *testing.T, frag pie.FragmentView, st pie.State[uint64]) pie.State[uint64] {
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
		st, global, done = BFS{Source: 1}.IncEval(context.Background(), frag, st, msgs, global)
		if err := frag.Err(); err != nil {
			t.Fatalf("fragment recorded an error during IncEval: %v", err)
		}
		if done {
			return st
		}
		msgs = st.Out
	}
	t.Fatalf("BFS did not converge within 20 supersteps")
	return st
}

// REGRESSION (unknown source): when no fragment owns Source there is nothing
// to seed and the Algorithm interface has no error channel, so the run must
// converge immediately to EMPTY Values — pinned here so a later "fix" does
// not fabricate a distance-0 entry on a partition that does not hold it.
func TestBFSUnknownSourceYieldsEmptyValues(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {}}, []uint64{1, 2})
	st, _ := BFS{Source: 999}.PEval(context.Background(), frag)
	if len(st.Value) != 0 {
		t.Fatalf("PEval seeded %v for a source this fragment does not own, want empty", st.Value)
	}
	if len(st.Out) != 0 {
		t.Fatalf("PEval emitted %d messages for an unowned source, want 0", len(st.Out))
	}
	st, _, done := BFS{Source: 999}.IncEval(context.Background(), frag, st, nil, struct{}{})
	if !done {
		t.Fatal("IncEval with no seed and no messages must report converged")
	}
	if len(st.Value) != 0 {
		t.Fatalf("Values = %v, want empty: source 999 is held by no fragment", st.Value)
	}
}

// REGRESSION (distance overflow): d+1 on math.MaxUint64 wraps to 0, which
// reads as "this vertex IS the source" and spawns a bogus second wave.
// Relax must saturate at MaxUint64 instead.
func TestBFSDistanceSaturatesAtMaxUint64(t *testing.T) {
	frag := memFragment(1, map[uint64][]uint64{1: {2}, 2: {}}, []uint64{1, 2})
	dist := map[uint64]uint64{1: math.MaxUint64}
	out := relax(frag, dist, map[uint64]uint64{1: math.MaxUint64})
	if got, ok := dist[2]; !ok || got != math.MaxUint64 {
		t.Fatalf("distance to 2 = %d (present %v), want MaxUint64 saturated, not wrapped 0", got, ok)
	}
	_ = out
}

package pie

import (
	"context"
	"fmt"
	"testing"

	"triegraph/internal/analytics"
)

// One partition holding a 3-cycle: every vertex ends at the component max.
func TestMaxIDPEvalPropagatesLocally(t *testing.T) {
	frag := &memFragment{
		pid:   1,
		graph: analytics.NewMapGraph(map[uint64][]uint64{1: {2}, 2: {3}, 3: {1}}),
		owns:  map[uint64]bool{1: true, 2: true, 3: true},
	}
	a := MaxID{}
	st, _ := a.PEval(context.Background(), frag)
	for _, v := range []uint64{1, 2, 3} {
		if got := st.Value[v]; got != 3 {
			t.Errorf("vertex %d = %d, want 3", v, got)
		}
	}
	if len(st.Out) != 0 {
		t.Errorf("no vertex leaves this partition, so no messages should be produced; got %d", len(st.Out))
	}
}

// A vertex whose neighbor lives elsewhere must produce a boundary message.
func TestMaxIDPEvalEmitsBoundaryMessages(t *testing.T) {
	frag := &memFragment{
		pid:     1,
		graph:   analytics.NewMapGraph(map[uint64][]uint64{1: {9}}),
		owns:    map[uint64]bool{1: true},
		ownerOf: map[uint64]PartitionID{9: 2},
	}
	st, _ := MaxID{}.PEval(context.Background(), frag)
	if len(st.Out) != 1 {
		t.Fatalf("got %d messages, want 1 for the one boundary edge", len(st.Out))
	}
	m := st.Out[0]
	if m.Dst != 2 || m.Vertex != 9 || m.Value != 1 {
		t.Errorf("message = %+v, want dst 2, vertex 9, value 1", m)
	}
}

// A boundary vertex raised by multiple local vertices must emit exactly one final
// message per (destination, vertex) pair, not duplicate messages during convergence.
func TestMaxIDSpreadEmitsSingleMessagePerBoundaryVertex(t *testing.T) {
	// Graph: local vertices 5→99, 7→99 where 99 is in partition 2.
	// Both 5 and 7 will update the local copy of 99 during spread convergence.
	// Spread must emit exactly one message for vertex 99 with the final max value (7).
	frag := &memFragment{
		pid:     1,
		graph:   analytics.NewMapGraph(map[uint64][]uint64{5: {99}, 7: {99}}),
		owns:    map[uint64]bool{5: true, 7: true},
		ownerOf: map[uint64]PartitionID{99: 2},
	}
	st, _ := MaxID{}.PEval(context.Background(), frag)

	// Count messages per (dst, vertex) pair.
	msgCount := make(map[[2]uint64]int)
	for _, m := range st.Out {
		key := [2]uint64{uint64(m.Dst), m.Vertex}
		msgCount[key]++
	}

	// Should have exactly one message for vertex 99→partition 2.
	key := [2]uint64{2, 99}
	if count, ok := msgCount[key]; !ok || count != 1 {
		t.Fatalf("messages for (dst=2, vertex=99): got %d, want 1. All messages: %+v", count, st.Out)
	}

	// Find the message and verify it has the final max value (7, not 5).
	for _, m := range st.Out {
		if m.Dst == 2 && m.Vertex == 99 {
			if m.Value != 7 {
				t.Errorf("message value = %d, want 7 (the max of 5 and 7)", m.Value)
			}
			return
		}
	}
	t.Fatal("message not found")
}

// A fragment that cannot resolve an owner records the failure instead of
// silently reporting "not owned by anyone". Without this the boundary edge is
// dropped and the run returns a partition-local answer that looks like a clean
// fixpoint.
func TestFragmentErrIsSticky(t *testing.T) {
	f := &memFragment{
		pid:   1,
		graph: analytics.NewMapGraph(map[uint64][]uint64{1: {9}}),
		owns:  map[uint64]bool{1: true},
		// 9 is deliberately absent from ownerOf, and failOwner makes that a
		// recorded error rather than a silent miss.
		failOwner: true,
	}
	if f.Err() != nil {
		t.Fatal("a fresh fragment must report no error")
	}
	MaxID{}.PEval(context.Background(), f)
	if f.Err() == nil {
		t.Error("Err() is nil after an unresolvable owner; the failure was swallowed")
	}
}

// REGRESSION: a converged IncEval must not carry a stale Out. IncEval returns
// the same State by value, so returning st untouched would resend whatever Out
// an earlier superstep left behind — and double-count it in Result.Messages.
// The runtime clears Out after sending today, so this is nil already via that
// path; the return value must be correct on its own.
func TestMaxIDConvergedIncEvalClearsStaleOut(t *testing.T) {
	frag := &memFragment{
		pid:   1,
		graph: analytics.NewMapGraph(map[uint64][]uint64{1: {}}),
		owns:  map[uint64]bool{1: true},
	}
	st := State[uint64]{
		Value: map[uint64]uint64{1: 1},
		Out:   []Msg[uint64]{{Dst: 2, Vertex: 9, Value: 1}},
	}
	st, _, done := MaxID{}.IncEval(context.Background(), frag, st, nil, struct{}{})
	if !done {
		t.Fatal("IncEval with nothing to do must report converged")
	}
	if len(st.Out) != 0 {
		t.Fatalf("converged IncEval returned %d stale messages, want 0", len(st.Out))
	}
}

// memFragment is an in-memory FragmentView for tests.
type memFragment struct {
	pid       PartitionID
	graph     analytics.MapGraph
	owns      map[uint64]bool
	ownerOf   map[uint64]PartitionID
	failOwner bool
	err       error
}

func (f *memFragment) Partition() PartitionID { return f.pid }
func (f *memFragment) Owns(v uint64) bool     { return f.owns[v] }
func (f *memFragment) OwnerOf(v uint64) (PartitionID, bool) {
	p, ok := f.ownerOf[v]
	if !ok {
		// Any miss is RECORDED sticky first-error-wins, mirroring prod
		// storeFragment: a silent (0, false) drops the boundary edge and
		// the run converges to a partition-local answer looking like a
		// clean fixpoint. Fixtures that never miss keep Err nil.
		// (failOwner is kept for the explicit failure-path test below;
		// the guard no longer depends on it.)
		if f.err == nil {
			f.err = fmt.Errorf("test: cannot resolve owner of %d", v)
		}
		return 0, false
	}
	return p, ok
}
func (f *memFragment) Vertices(yield func(v uint64) bool) {
	for v := range f.owns {
		if !yield(v) {
			return
		}
	}
}
func (f *memFragment) Graph() analytics.GraphView { return f.graph }
func (f *memFragment) Err() error                 { return f.err }

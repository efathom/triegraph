package pie

import (
	"context"
	"testing"

	"triegraph/internal/analytics"
)

// One partition holding a 3-cycle: every vertex ends at the component max.
func TestMaxIDPEvalPropagatesLocally(t *testing.T) {
	frag := &memFragment{
		pid:   1,
		graph: analytics.MapGraph{1: {2}, 2: {3}, 3: {1}},
		owns:  map[uint64]bool{1: true, 2: true, 3: true},
	}
	a := MaxID{}
	st := a.PEval(context.Background(), frag)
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
		pid:   1,
		graph: analytics.MapGraph{1: {9}},
		owns:  map[uint64]bool{1: true},
		ownerOf: map[uint64]PartitionID{9: 2},
	}
	st := MaxID{}.PEval(context.Background(), frag)
	if len(st.Out) != 1 {
		t.Fatalf("got %d messages, want 1 for the one boundary edge", len(st.Out))
	}
	m := st.Out[0]
	if m.Dst != 2 || m.Vertex != 9 || m.Value != 1 {
		t.Errorf("message = %+v, want dst 2, vertex 9, value 1", m)
	}
}

// memFragment is an in-memory FragmentView for tests.
type memFragment struct {
	pid     PartitionID
	graph   analytics.MapGraph
	owns    map[uint64]bool
	ownerOf map[uint64]PartitionID
}

func (f *memFragment) Partition() PartitionID { return f.pid }
func (f *memFragment) Owns(v uint64) bool     { return f.owns[v] }
func (f *memFragment) OwnerOf(v uint64) (PartitionID, bool) {
	p, ok := f.ownerOf[v]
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

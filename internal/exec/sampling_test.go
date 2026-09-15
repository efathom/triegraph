package exec

import (
	"testing"

	"triegraph/internal/index"
)

func buildRing(t *testing.T, edges [][3]uint64) *index.Ring {
	t.Helper()
	var b index.RingBuilder
	for _, e := range edges {
		b.Add(e[0], uint16(e[1]), e[2])
	}
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A clean vertex whose out-adjacency lives in exactly one snapshot run is
// the fast path: a zero-copy view, no materialization.
func TestTieredOutRunFastPath(t *testing.T) {
	snap := buildRing(t, [][3]uint64{{1, 7, 2}, {1, 7, 3}})
	defer snap.Close()
	s := NewTieredCursorSource(snap, nil, nil, []uint16{7}, func(uint64) bool { return false })

	v, ok := s.OutRun(1)
	if !ok {
		t.Fatal("clean single-etype vertex did not take the fast path")
	}
	defer v.Release()
	if v.Len() != 2 || v.At(0) != 2 || v.At(1) != 3 {
		t.Fatalf("view = %d entries [%d %d], want [2 3]", v.Len(), v.At(0), v.At(1))
	}
}

// A dirty vertex may have edges the snapshot never saw. The snapshot cannot
// answer it, so the fast path must decline before touching the Ring.
func TestTieredOutRunDeclinesDirtyVertex(t *testing.T) {
	snap := buildRing(t, [][3]uint64{{1, 7, 2}})
	defer snap.Close()
	s := NewTieredCursorSource(snap, nil, nil, []uint16{7}, func(vid uint64) bool { return vid == 1 })

	if _, ok := s.OutRun(1); ok {
		t.Fatal("fast path taken for a dirty vertex")
	}
}

// When the delta run also holds edges for this vertex, the answer spans two
// runs and neither alone is complete.
func TestTieredOutRunDeclinesDeltaOverlap(t *testing.T) {
	snap := buildRing(t, [][3]uint64{{1, 7, 2}})
	defer snap.Close()
	delta := buildRing(t, [][3]uint64{{1, 7, 9}})
	defer delta.Close()
	s := NewTieredCursorSource(snap, delta, nil, []uint16{7}, func(uint64) bool { return false })

	if _, ok := s.OutRun(1); ok {
		t.Fatal("fast path taken while the delta run also holds this vertex")
	}
}

// Two edge types means two runs, and merging them would have to dedupe --
// a neighbour reachable by both types must be drawn once, not twice. There
// is no contiguous view of that, so decline.
func TestTieredOutRunDeclinesMultipleEdgeTypes(t *testing.T) {
	snap := buildRing(t, [][3]uint64{{1, 7, 2}, {1, 8, 3}})
	defer snap.Close()
	s := NewTieredCursorSource(snap, nil, nil, []uint16{7, 8}, func(uint64) bool { return false })

	if _, ok := s.OutRun(1); ok {
		t.Fatal("fast path taken across two edge types")
	}
	// Restricted to one type, the same vertex IS answerable -- this is the
	// path typed PPR (relTypes:['KNOWS']) takes.
	v, ok := s.OutRunTyped(1, []uint16{7})
	if !ok {
		t.Fatal("typed request for a single edge type did not take the fast path")
	}
	defer v.Release()
	if v.Len() != 1 || v.At(0) != 2 {
		t.Fatalf("typed view = %d entries, first %d; want [2]", v.Len(), v.At(0))
	}
}

// A vertex with no snapshot run at all, clean and absent from the delta:
// the snapshot proves it has no edges, so the answer is an empty view --
// not a decline that would send the caller to a store cursor to learn
// the same thing.
func TestTieredOutRunAnswersAbsentVertexAsEmpty(t *testing.T) {
	snap := buildRing(t, [][3]uint64{{1, 7, 2}})
	defer snap.Close()
	s := NewTieredCursorSource(snap, nil, nil, []uint16{7}, func(uint64) bool { return false })

	v, ok := s.OutRun(42)
	if !ok {
		t.Fatal("a provably empty vertex was declined")
	}
	defer v.Release()
	if v.Len() != 0 {
		t.Fatalf("empty view has %d keys", v.Len())
	}
	// Dirty: the snapshot proves nothing.
	d := NewTieredCursorSource(snap, nil, nil, []uint16{7}, func(uint64) bool { return true })
	if _, ok := d.OutRun(42); ok {
		t.Fatal("fast path taken for a dirty vertex")
	}
}

// No snapshot configured at all.
func TestTieredOutRunDeclinesWithoutSnapshot(t *testing.T) {
	s := NewTieredCursorSource(nil, nil, nil, []uint16{7}, nil)
	if _, ok := s.OutRun(1); ok {
		t.Fatal("fast path taken with no snapshot")
	}
}

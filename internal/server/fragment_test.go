package server

import (
	"errors"
	"testing"

	"triegraph/internal/index"
	"triegraph/internal/pie"
)

type stubResolver struct {
	owner map[uint64]pie.PartitionID
	err   error
}

func (s stubResolver) OwnerOf(vid uint64) (pie.PartitionID, error) {
	if s.err != nil {
		return 0, s.err
	}
	p, ok := s.owner[vid]
	if !ok {
		return 0, errors.New("no route")
	}
	return p, nil
}

// A resolvable vertex names its partition.
func TestStoreFragmentOwnerOfResolvesThroughTheDirectory(t *testing.T) {
	f := &storeFragment{pid: 1, own: stubResolver{owner: map[uint64]pie.PartitionID{9: 2}}}
	got, ok := f.OwnerOf(9)
	if !ok || got != 2 {
		t.Fatalf("OwnerOf(9) = %d, %v; want 2, true", got, ok)
	}
	if f.Err() != nil {
		t.Errorf("a successful resolution recorded an error: %v", f.Err())
	}
}

// REGRESSION: a resolver failure must be RECORDED, not swallowed. Returning
// "not owned" silently drops the boundary edge, and the run then returns a
// partition-local answer that looks like a clean fixpoint — the exact bug this
// work exists to remove.
func TestStoreFragmentRecordsAResolverFailure(t *testing.T) {
	f := &storeFragment{pid: 1, own: stubResolver{err: errors.New("directory unavailable")}}
	if _, ok := f.OwnerOf(9); ok {
		t.Fatal("OwnerOf reported an owner despite the resolver failing")
	}
	if f.Err() == nil {
		t.Fatal("the resolver failure was swallowed; Err() is nil")
	}
}

// fakeCursorSource is a minimal exec.CursorSource for exercising cursorGraph
// directly, without a live cluster.Node behind it. Out is unused by these
// tests (cursorGraph.InNeighbors must go through In, not Out) so it always
// returns an empty cursor -- a test that accidentally hit Out instead would
// then see no neighbours and fail loudly, rather than passing by accident.
type fakeCursorSource struct {
	in    map[uint64][]uint64
	inErr error // when set, In returns a cursor that fails immediately
}

func (s fakeCursorSource) Out(uint64) index.Cursor { return index.NewSliceCursor(nil) }
func (s fakeCursorSource) In(vid uint64) index.Cursor {
	if s.inErr != nil {
		return index.NewErrCursor(s.inErr)
	}
	return index.NewSliceCursor(s.in[vid])
}

// InNeighbors must mirror OutNeighbors' contract: a full iteration yields
// every in-neighbour, in cursor order, and records no error.
func TestCursorGraphInNeighborsReturnsEveryInNeighbor(t *testing.T) {
	src := fakeCursorSource{in: map[uint64][]uint64{3: {1, 2}}}
	frag := &storeFragment{pid: 1}
	g := cursorGraph{src: src, frag: frag}

	var got []uint64
	g.InNeighbors(3, func(w uint64) bool {
		got = append(got, w)
		return true
	})
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("InNeighbors(3) = %v, want [1 2]", got)
	}
	if frag.Err() != nil {
		t.Errorf("a clean scan recorded an error: %v", frag.Err())
	}
}

// Early stop must be honoured, matching OutNeighbors' contract.
func TestCursorGraphInNeighborsStopsEarly(t *testing.T) {
	src := fakeCursorSource{in: map[uint64][]uint64{3: {1, 2}}}
	frag := &storeFragment{pid: 1}
	g := cursorGraph{src: src, frag: frag}

	n := 0
	g.InNeighbors(3, func(uint64) bool { n++; return false })
	if n != 1 {
		t.Errorf("yield called %d times after returning false, want 1", n)
	}
}

// REGRESSION: a cursor failure must be RECORDED on the fragment. Returning
// silently reads back as "this vertex has no in-neighbours" -- a silently
// short answer for a graph algorithm, the same failure class OutNeighbors'
// doc comment (fragment.go) already warns about.
func TestCursorGraphInNeighborsRecordsACursorFailure(t *testing.T) {
	src := fakeCursorSource{inErr: errors.New("scan failed")}
	frag := &storeFragment{pid: 1}
	g := cursorGraph{src: src, frag: frag}

	g.InNeighbors(3, func(uint64) bool { return true })
	if frag.Err() == nil {
		t.Fatal("the cursor failure was swallowed; Err() is nil")
	}
}

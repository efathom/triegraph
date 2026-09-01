package server

import (
	"errors"
	"testing"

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

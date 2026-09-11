package kv

import (
	"errors"
	"testing"
)

// In managed mode Badger cannot reclaim a superseded version unless it is
// told no reader will ask for it: without a discard timestamp it must
// assume some future read might name any past one, so every version is
// kept forever.
//
// That matters because the read cost of a versioned key grows with how
// many versions it has (see BenchmarkReadCost in internal/txn). Unbounded
// version retention is the same unbounded read cost the Percolator route
// was rejected for, arriving by a different door.
func TestManagedVersionsAreRetainedWithoutADiscardTimestamp(t *testing.T) {
	s, err := Open(Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	key := VertexPropKey(1, 7, 1)
	for ts := uint64(1); ts <= 20; ts++ {
		if err := s.ApplyOpsAt(ts, []Op{{Key: key, Val: []byte{byte(ts)}}}); err != nil {
			t.Fatal(err)
		}
	}
	// Every historical version is still readable, which is the same thing
	// as saying none were reclaimed.
	for ts := uint64(1); ts <= 20; ts++ {
		var got []byte
		if err := s.ViewAt(ts, func(x *Txn) error {
			v, err := x.Get(key)
			got = append([]byte(nil), v...)
			return err
		}); err != nil {
			t.Fatalf("read at ts %d: %v", ts, err)
		}
		if len(got) != 1 || got[0] != byte(ts) {
			t.Fatalf("read at ts %d returned %v, want the version written at that ts", ts, got)
		}
	}
}

// With a discard timestamp set, reads below it are refused rather than
// silently answered from a version that may or may not still exist. A
// caller that asks for a reclaimed snapshot must be told, not guessed at.
func TestReadingBelowTheDiscardTimestampIsRefused(t *testing.T) {
	s, err := Open(Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	key := VertexPropKey(1, 7, 1)
	for ts := uint64(1); ts <= 20; ts++ {
		if err := s.ApplyOpsAt(ts, []Op{{Key: key, Val: []byte{byte(ts)}}}); err != nil {
			t.Fatal(err)
		}
	}
	s.SetDiscardBelow(10)

	err = s.ViewAt(5, func(x *Txn) error {
		_, err := x.Get(key)
		return err
	})
	if !errors.Is(err, ErrSnapshotTooOld) {
		t.Errorf("reading below the discard timestamp returned %v, want ErrSnapshotTooOld", err)
	}
	// At or above it, reads still work.
	if err := s.ViewAt(15, func(x *Txn) error {
		_, err := x.Get(key)
		return err
	}); err != nil {
		t.Errorf("reading above the discard timestamp failed: %v", err)
	}
}

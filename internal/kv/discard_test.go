package kv

import (
	"errors"
	"fmt"
	"sync"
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

// The discard timestamp only moves forward. Lowering it would declare
// readable a snapshot whose versions compaction may already have
// reclaimed, and concurrent callers that each computed their own value
// must not leave it at the smaller one.
func TestTheDiscardTimestampNeverGoesBack(t *testing.T) {
	s, err := Open(Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	s.SetDiscardBelow(100)
	s.SetDiscardBelow(40)
	if got := s.DiscardBelow(); got != 100 {
		t.Fatalf("discard = %d after a lower value, want it to stay at 100", got)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	watched := make(chan error, 1)
	go func() {
		last := s.DiscardBelow()
		for {
			select {
			case <-stop:
				watched <- nil
				return
			default:
			}
			if now := s.DiscardBelow(); now < last {
				watched <- fmt.Errorf("discard went back from %d to %d", last, now)
				return
			} else {
				last = now
			}
		}
	}()
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 50 {
				s.SetDiscardBelow(uint64(100 + (i*37+j*11)%500))
			}
		}()
	}
	wg.Wait()
	close(stop)
	if err := <-watched; err != nil {
		t.Fatal(err)
	}
	var want uint64
	for i := range 64 {
		for j := range 50 {
			want = max(want, uint64(100+(i*37+j*11)%500))
		}
	}
	if got := s.DiscardBelow(); got != want {
		t.Errorf("discard = %d after concurrent callers, want the largest, %d", got, want)
	}
}

// A replicated write can land at a version below the discard timestamp: a
// direct commit at its commitTS, a moved or installed row at the version
// it had, a replica replaying its log. None of them may take the process
// down. (Badger's conflict bookkeeping asserts every commit is at or above
// the discard; a managed store does no conflict detection of its own.)
func TestWritesBelowTheDiscardTimestampLand(t *testing.T) {
	s, err := Open(Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.ApplyOpsAt(200, []Op{{Key: []byte("a"), Val: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	s.SetDiscardBelow(100)

	if err := s.ApplyOpsAt(50, []Op{{Key: []byte("b"), Val: []byte("b")}}); err != nil {
		t.Fatalf("ApplyOpsAt below the discard: %v", err)
	}
	if err := s.ApplyVersionedOps([]Op{{Key: []byte("c"), Val: []byte("c"), Version: 50},
		{Key: []byte("d"), Val: []byte("d"), Version: 150}}); err != nil {
		t.Fatalf("ApplyVersionedOps: %v", err)
	}
	if err := s.ApplyOpsVersionsFirst(300, []Op{{Key: []byte("e"), Val: []byte("e"), Version: 60},
		{Key: []byte("f"), Val: []byte("f")}}); err != nil {
		t.Fatalf("ApplyOpsVersionsFirst: %v", err)
	}
	if err := s.ViewAt(300, func(x *Txn) error {
		for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
			if _, err := x.Get([]byte(k)); err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

package txn

import (
	"errors"
	"testing"

	"triegraph/internal/kv"
)

func testStore(t *testing.T) *kv.Store {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func write(t *testing.T, s *kv.Store, fn func(*kv.Txn) error) error {
	t.Helper()
	return s.Update(fn)
}

func put(key, val string) Mutation {
	return Mutation{Key: []byte(key), Value: []byte(val), Kind: KindPut}
}

func TestPrewriteThenCommit(t *testing.T) {
	s := testStore(t)
	k := []byte("k")

	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, 100, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		l, ok, err := ReadLock(x, 1, k)
		if err != nil || !ok {
			t.Fatalf("no lock after prewrite: %v", err)
		}
		if l.StartTS != 100 || !l.IsPrimary(k) {
			t.Errorf("lock = %+v", l)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := write(t, s, func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{k}, 100, 200)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		if _, ok, _ := ReadLock(x, 1, k); ok {
			t.Error("the lock survived the commit")
		}
		w, commitTS, ok, err := LatestWrite(x, 1, k, ^uint64(0))
		if err != nil || !ok {
			t.Fatalf("no commit record: %v", err)
		}
		if w.StartTS != 100 || commitTS != 200 || !w.Committed() {
			t.Errorf("write record = %+v at %d", w, commitTS)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Conflict 1: a live lock. Percolator does NOT wait — waiting converts a
// conflict into a deadlock risk between coordinators.
func TestPrewriteAbortsOnALiveLock(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "a")}, k, 100, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "b")}, k, 110, 3000)
	})
	if !errors.Is(err, ErrKeyLocked) {
		t.Errorf("prewrite over a live lock = %v, want ErrKeyLocked", err)
	}
}

// Conflict 2: someone committed under us since our snapshot. THE
// write-write check that makes this snapshot isolation.
func TestPrewriteAbortsOnANewerCommit(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	if err := write(t, s, func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("k", "a")}, k, 100, 3000); err != nil {
			return err
		}
		return CommitKeys(x, 1, [][]byte{k}, 100, 200)
	}); err != nil {
		t.Fatal(err)
	}
	err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "b")}, k, 150, 3000)
	})
	if !errors.Is(err, ErrWriteConflict) {
		t.Errorf("prewrite under a newer commit = %v, want ErrWriteConflict", err)
	}
}

func TestPrewriteAllowsAnOlderCommit(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	if err := write(t, s, func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("k", "a")}, k, 100, 3000); err != nil {
			return err
		}
		return CommitKeys(x, 1, [][]byte{k}, 100, 200)
	}); err != nil {
		t.Fatal(err)
	}
	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "b")}, k, 300, 3000)
	}); err != nil {
		t.Errorf("a prewrite after an older commit was refused: %v", err)
	}
}

// A coordinator retrying after a timeout must not abort itself.
func TestPrewriteIsIdempotentForItsOwnLock(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	for i := 0; i < 3; i++ {
		if err := write(t, s, func(x *kv.Txn) error {
			return Prewrite(x, 1, []Mutation{put("k", "v")}, k, 100, 3000)
		}); err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
	}
}

func TestRollbackLeavesATombstone(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v")}, k, 100, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := write(t, s, func(x *kv.Txn) error {
		return RollbackKeys(x, 1, [][]byte{k}, 100)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		if _, ok, _ := ReadLock(x, 1, k); ok {
			t.Error("the lock survived the rollback")
		}
		w, _, ok, err := LatestWrite(x, 1, k, ^uint64(0))
		if err != nil || !ok {
			t.Fatal("rollback left no record; a reader cannot tell aborted from undecided")
		}
		if w.Committed() {
			t.Error("the rollback record reports as committed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLatestWriteRespectsTheReadTimestamp(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	for _, c := range []struct{ start, commit uint64 }{{100, 200}, {300, 400}} {
		c := c
		if err := write(t, s, func(x *kv.Txn) error {
			if err := Prewrite(x, 1, []Mutation{put("k", "v")}, k, c.start, 3000); err != nil {
				return err
			}
			return CommitKeys(x, 1, [][]byte{k}, c.start, c.commit)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		w, ts, ok, err := LatestWrite(x, 1, k, 350)
		if err != nil || !ok {
			t.Fatalf("no visible write at ts=350: %v", err)
		}
		if ts != 200 || w.StartTS != 100 {
			t.Errorf("a read at 350 saw the commit at %d; the 400 commit must be invisible", ts)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

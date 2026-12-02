package txn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"triegraph/internal/kv"
)

// The direct keyspace needs Badger's versions, so every test here runs on a
// managed store. Apply steps commit at a store timestamp above every data
// version the test writes, as the Raft apply path's fresh store_ts would.
func managedStore(t *testing.T) *kv.Store {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func setAt(t *testing.T, s *kv.Store, ts uint64, key, val []byte) {
	t.Helper()
	if err := s.UpdateAt(ts, func(x *kv.Txn) error { return x.Set(key, val) }); err != nil {
		t.Fatal(err)
	}
}

func directLocks(t *testing.T, s *kv.Store, pid uint32) map[string]Lock {
	t.Helper()
	got := map[string]Lock{}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		return DirectLocks(x, pid, func(key []byte, l Lock) error {
			got[string(key)] = l
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func counterAt(t *testing.T, s *kv.Store, key []byte) uint64 {
	t.Helper()
	var n uint64
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		n = binary.BigEndian.Uint64(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDirectLockRoundTripsAndOldLocksDecodeAsPercolator(t *testing.T) {
	in := Lock{Primary: []byte("p"), StartTS: 7, Kind: KindPut, TTLMillis: 3000,
		Direct: true, Value: []byte("staged")}
	out, err := DecodeLock(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !out.Direct || !bytes.Equal(out.Value, in.Value) || out.StartTS != 7 ||
		out.Kind != KindPut || !bytes.Equal(out.Primary, in.Primary) {
		t.Errorf("direct lock round-tripped to %+v", out)
	}
	// A direct delete stages no value and must still round-trip as direct.
	del := Lock{Primary: []byte("p"), StartTS: 7, Kind: KindDelete, Direct: true}
	if out, err := DecodeLock(del.Encode()); err != nil || !out.Direct || out.Kind != KindDelete {
		t.Errorf("direct delete lock = %+v, %v", out, err)
	}
	// A Percolator lock keeps its exact old bytes, so records written before
	// this field existed decode as non-direct.
	old := Lock{Primary: []byte("p"), StartTS: 7, Kind: KindPut, TTLMillis: 3000}
	if len(old.Encode()) != 19+1 {
		t.Errorf("percolator lock is %d bytes, want the old 20", len(old.Encode()))
	}
	if out, err := DecodeLock(old.Encode()); err != nil || out.Direct || out.Value != nil {
		t.Errorf("old lock decoded as %+v, %v", out, err)
	}
}

func TestDirectPrewriteConflictsOnANewerVersion(t *testing.T) {
	s := managedStore(t)
	k, other := []byte("k"), []byte("other")
	setAt(t, s, 50, k, []byte("v50"))

	// other is checked first and is clean: a conflict later in the batch
	// must still leave nothing staged for it.
	err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("other", "o"), put("k", "v")}, nil, other, 40, 3000)
	})
	if !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("prewrite over a newer version = %v, want ErrWriteConflict", err)
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("a rejected prewrite left locks: %v", got)
	}
}

func TestDirectPrewriteConflictsOnAnotherLock(t *testing.T) {
	s := managedStore(t)
	k := []byte("k")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "a")}, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "b")}, nil, k, 45, 3000)
	})
	if !errors.Is(err, ErrKeyLocked) {
		t.Fatalf("second prewrite = %v, want ErrKeyLocked", err)
	}
	if l, _, ok := IsLocked(err); !ok || l.StartTS != 40 {
		t.Errorf("the rejection does not carry the blocking lock: %v", err)
	}
	// Retrying our own prewrite is not a conflict with ourselves.
	if err := s.UpdateAt(102, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "a")}, nil, k, 40, 3000)
	}); err != nil {
		t.Errorf("re-applying our own prewrite = %v", err)
	}
	if got := directLocks(t, s, 1); len(got) != 1 || got["k"].StartTS != 40 ||
		string(got["k"].Value) != "a" || !got["k"].Direct {
		t.Errorf("locks = %+v", got)
	}
}

func TestDirectPrewriteValidatesReadsWithoutLockingThem(t *testing.T) {
	s := managedStore(t)
	k, r := []byte("k"), []byte("r")
	setAt(t, s, 50, r, []byte("exists"))

	err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, [][]byte{r}, k, 40, 3000)
	})
	if !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("read versioned after start = %v, want ErrWriteConflict", err)
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("a rejected prewrite left locks: %v", got)
	}

	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, [][]byte{r}, k, 60, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	got := directLocks(t, s, 1)
	if _, ok := got["r"]; ok {
		t.Error("a read key was locked")
	}
	if _, ok := got["k"]; !ok {
		t.Error("the written key was not locked")
	}

	// A read of a key another transaction holds is a conflict too.
	err = s.UpdateAt(102, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("z", "v")}, [][]byte{k}, []byte("z"), 70, 3000)
	})
	if !errors.Is(err, ErrKeyLocked) {
		t.Errorf("read of a locked key = %v, want ErrKeyLocked", err)
	}
}

func TestDirectCommitReturnsRowsAtCommitTSAndDropsLocks(t *testing.T) {
	s := managedStore(t)
	k1, k2 := []byte("k1"), []byte("k2")
	c1, c2 := []byte("c1"), []byte("c2")
	setAt(t, s, 10, c1, binary.BigEndian.AppendUint64(nil, 5))

	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k1", "v1"), {Key: k2, Kind: KindDelete}},
			nil, k1, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	var rows []kv.Op
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		var err error
		rows, err = DirectCommit(x, 1, [][]byte{k1, k2},
			[]CounterDelta{{Key: c1, Delta: -2}, {Key: c2, Delta: 3}}, true, 40, 70)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	want := []kv.Op{
		{Key: k1, Val: []byte("v1"), Version: 70},
		{Key: k2, Delete: true, Version: 70},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %+v, want %+v", rows, want)
	}
	for i := range want {
		if !bytes.Equal(rows[i].Key, want[i].Key) || !bytes.Equal(rows[i].Val, want[i].Val) ||
			rows[i].Delete != want[i].Delete || rows[i].Version != want[i].Version {
			t.Errorf("row %d = %+v, want %+v", i, rows[i], want[i])
		}
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("locks survived the commit: %v", got)
	}
	if n := counterAt(t, s, c1); n != 3 {
		t.Errorf("c1 = %d, want 5-2 = 3", n)
	}
	if n := counterAt(t, s, c2); n != 3 {
		t.Errorf("c2 = %d, want 3", n)
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		st, ts, err := PrimaryStatus(x, 1, k1, 40)
		if err != nil {
			return err
		}
		if st != StatusCommitted || ts != 70 {
			t.Errorf("primary status = %v at %d, want committed at 70", st, ts)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectCommitIsIdempotent(t *testing.T) {
	s := managedStore(t)
	k1, k2, c := []byte("k1"), []byte("k2"), []byte("c")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a"), put("k2", "b")}, nil, k1, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	commit := func(ts uint64) ([]kv.Op, error) {
		var rows []kv.Op
		err := s.UpdateAt(ts, func(x *kv.Txn) error {
			var err error
			rows, err = DirectCommit(x, 1, [][]byte{k1, k2}, []CounterDelta{{Key: c, Delta: 1}}, true, 40, 70)
			return err
		})
		return rows, err
	}
	if rows, err := commit(101); err != nil || len(rows) != 2 {
		t.Fatalf("first commit = %d rows, %v", len(rows), err)
	}
	rows, err := commit(102)
	if err != nil {
		t.Fatalf("retried commit = %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("retried commit returned rows %+v", rows)
	}
	if n := counterAt(t, s, c); n != 1 {
		t.Errorf("counter = %d after a retried commit, want 1", n)
	}
}

func TestDirectCommitWithoutALockIsRefused(t *testing.T) {
	s := managedStore(t)
	err := s.UpdateAt(100, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{[]byte("k")}, nil, false, 40, 70)
		return err
	})
	if !errors.Is(err, ErrNoLock) || !IsRejection(err) {
		t.Errorf("commit of an unlocked key = %v, want the ErrNoLock rejection", err)
	}
}

func TestDirectCommitRefusesAPrimaryFlagThatDisagreesWithTheLocks(t *testing.T) {
	s := managedStore(t)
	k := []byte("k")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// Committing the primary key without recording the decision would write
	// rows that every resolver then reads as rolled back.
	err := s.UpdateAt(101, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k}, nil, false, 40, 70)
		return err
	})
	if !errors.Is(err, ErrMalformedCommand) {
		t.Errorf("committing the primary as a secondary = %v, want ErrMalformedCommand", err)
	}
}

func TestDirectRollbackRecordsTheDecisionOnThePrimary(t *testing.T) {
	s := managedStore(t)
	k1, k2 := []byte("k1"), []byte("k2")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a"), put("k2", "b")}, nil, k1, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectRollback(x, 1, [][]byte{k1, k2}, true, 40)
	}); err != nil {
		t.Fatal(err)
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("locks survived the rollback: %v", got)
	}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		st, _, err := PrimaryStatus(x, 1, k1, 40)
		if err != nil {
			return err
		}
		if st != StatusRolledBack {
			t.Errorf("primary status = %v, want rolled back", st)
		}
		// A record, not an absence: no record at all also reads as rolled
		// back, but only the record stops a late prewrite reviving it.
		rec, _, found, err := LatestWrite(x, 1, k1, ^uint64(0))
		if err != nil {
			return err
		}
		if !found || rec.Kind != KindRollback || rec.StartTS != 40 {
			t.Errorf("primary write record = %+v (found %v), want a rollback for 40", rec, found)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The record is final: a prewrite of the same transaction retried after
	// it must not stage the primary again.
	err := s.UpdateAt(102, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a")}, nil, k1, 40, 3000)
	})
	if !errors.Is(err, ErrAlreadyRolledBack) {
		t.Errorf("prewrite after rollback = %v, want ErrAlreadyRolledBack", err)
	}
	// And a commit arriving after it is refused.
	err = s.UpdateAt(103, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k1}, nil, true, 40, 70)
		return err
	})
	if !errors.Is(err, ErrNoLock) {
		t.Errorf("commit after rollback = %v, want ErrNoLock", err)
	}
}

func TestDirectRollbackRefusesACommittedTransaction(t *testing.T) {
	s := managedStore(t)
	k := []byte("k")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k}, nil, true, 40, 70)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err := s.UpdateAt(102, func(x *kv.Txn) error {
		return DirectRollback(x, 1, [][]byte{k}, true, 40)
	})
	if !errors.Is(err, ErrAlreadyCommitted) {
		t.Errorf("rollback after commit = %v, want ErrAlreadyCommitted", err)
	}
}

// The replicated commands carry everything the pure functions take.
func TestDirectCommandsApply(t *testing.T) {
	s := managedStore(t)
	k, r, c := []byte("k"), []byte("r"), []byte("c")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, DirectPrewriteCommand(1, []Mutation{put("k", "v")},
			[][]byte{r}, k, 40, 3000))
	}); err != nil {
		t.Fatal(err)
	}
	if got := directLocks(t, s, 1); len(got) != 1 || string(got["k"].Value) != "v" {
		t.Fatalf("locks after the prewrite command = %+v", got)
	}

	// A commit through ApplyCommand would drop its rows on the floor.
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, DirectCommitCommand(1, [][]byte{k}, nil, true, 40, 70))
	}); err == nil || IsRejection(err) {
		t.Errorf("direct commit through ApplyCommand = %v, want a non-rejection refusal", err)
	}

	var rows []kv.Op
	if err := s.UpdateAt(102, func(x *kv.Txn) error {
		var err error
		rows, err = ApplyDirectCommit(x, 1, DirectCommitCommand(1, [][]byte{k},
			[]CounterDelta{{Key: c, Delta: 2}}, true, 40, 70))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0].Val) != "v" || rows[0].Version != 70 {
		t.Errorf("rows = %+v", rows)
	}
	if n := counterAt(t, s, c); n != 2 {
		t.Errorf("counter = %d, want 2", n)
	}

	// Rollback of a second transaction through its command.
	k2 := []byte("k2")
	if err := s.UpdateAt(103, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, DirectPrewriteCommand(1, []Mutation{put("k2", "v")}, nil, k2, 80, 3000))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAt(104, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, DirectRollbackCommand(1, [][]byte{k2}, true, 80))
	}); err != nil {
		t.Fatal(err)
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("locks after the rollback command = %+v", got)
	}

	// A misrouted command is refused before it runs.
	_, err := ApplyDirectCommit(nil, 2, DirectCommitCommand(1, nil, nil, false, 40, 70))
	if !errors.Is(err, ErrMalformedCommand) {
		t.Errorf("misrouted direct commit = %v, want ErrMalformedCommand", err)
	}
}

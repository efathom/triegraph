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
	withCounters := Lock{Primary: []byte("p"), StartTS: 7, Kind: KindPut, Direct: true,
		Value: []byte("v"), Counters: []CounterDelta{{Key: []byte("c1"), Delta: -3}, {Key: []byte("c2"), Delta: 1 << 40}}}
	out, err = DecodeLock(withCounters.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Counters) != 2 || string(out.Counters[0].Key) != "c1" || out.Counters[0].Delta != -3 ||
		string(out.Counters[1].Key) != "c2" || out.Counters[1].Delta != 1<<40 || string(out.Value) != "v" {
		t.Errorf("counters round-tripped to %+v", out)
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
		return DirectPrewrite(x, 1, []Mutation{put("other", "o"), put("k", "v")}, nil, nil, nil, nil, other, 40, 3000)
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
		return DirectPrewrite(x, 1, []Mutation{put("k", "a")}, nil, nil, nil, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "b")}, nil, nil, nil, nil, k, 45, 3000)
	})
	if !errors.Is(err, ErrKeyLocked) {
		t.Fatalf("second prewrite = %v, want ErrKeyLocked", err)
	}
	if l, _, ok := IsLocked(err); !ok || l.StartTS != 40 {
		t.Errorf("the rejection does not carry the blocking lock: %v", err)
	}
	// Retrying our own prewrite is not a conflict with ourselves.
	if err := s.UpdateAt(102, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "a")}, nil, nil, nil, nil, k, 40, 3000)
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
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, [][]byte{r}, nil, nil, nil, k, 40, 3000)
	})
	if !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("read versioned after start = %v, want ErrWriteConflict", err)
	}
	if got := directLocks(t, s, 1); len(got) != 0 {
		t.Errorf("a rejected prewrite left locks: %v", got)
	}

	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, [][]byte{r}, nil, nil, nil, k, 60, 3000)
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
		return DirectPrewrite(x, 1, []Mutation{put("z", "v")}, [][]byte{k}, nil, nil, nil, []byte("z"), 70, 3000)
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
			nil, nil,
			[]CounterDelta{{Key: c1, Delta: -2}, {Key: c2, Delta: 3}}, nil,
			k1, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	var rows []kv.Op
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		var err error
		rows, err = DirectCommit(x, 1, [][]byte{k1, k2}, true, 40, 70)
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
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a"), put("k2", "b")}, nil, nil,
			[]CounterDelta{{Key: c, Delta: 1}}, nil,
			k1, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	commit := func(ts uint64) ([]kv.Op, error) {
		var rows []kv.Op
		err := s.UpdateAt(ts, func(x *kv.Txn) error {
			var err error
			rows, err = DirectCommit(x, 1, [][]byte{k1, k2}, true, 40, 70)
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
		_, err := DirectCommit(x, 1, [][]byte{[]byte("k")}, false, 40, 70)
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
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, nil, nil, nil, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// Committing the primary key without recording the decision would write
	// rows that every resolver then reads as rolled back.
	err := s.UpdateAt(101, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k}, false, 40, 70)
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
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a"), put("k2", "b")}, nil, nil, nil, nil, k1, 40, 3000)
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
		return DirectPrewrite(x, 1, []Mutation{put("k1", "a")}, nil, nil, nil, nil, k1, 40, 3000)
	})
	if !errors.Is(err, ErrAlreadyRolledBack) {
		t.Errorf("prewrite after rollback = %v, want ErrAlreadyRolledBack", err)
	}
	// And a commit arriving after it is refused.
	err = s.UpdateAt(103, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k1}, true, 40, 70)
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
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, nil, nil, nil, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		_, err := DirectCommit(x, 1, [][]byte{k}, true, 40, 70)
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
			[][]byte{r}, nil,
			[]CounterDelta{{Key: c, Delta: 2}}, nil,
			k, 40, 3000))
	}); err != nil {
		t.Fatal(err)
	}
	if got := directLocks(t, s, 1); len(got) != 1 || string(got["k"].Value) != "v" {
		t.Fatalf("locks after the prewrite command = %+v", got)
	}

	// A commit through ApplyCommand would drop its rows on the floor.
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, DirectCommitCommand(1, [][]byte{k}, true, 40, 70))
	}); err == nil || IsRejection(err) {
		t.Errorf("direct commit through ApplyCommand = %v, want a non-rejection refusal", err)
	}

	var rows []kv.Op
	if err := s.UpdateAt(102, func(x *kv.Txn) error {
		var err error
		rows, err = ApplyDirectCommit(x, 1, DirectCommitCommand(1, [][]byte{k}, true, 40, 70))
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
		return ApplyCommand(x, 1, DirectPrewriteCommand(1, []Mutation{put("k2", "v")}, nil, nil, nil, nil, k2, 80, 3000))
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
	_, err := ApplyDirectCommit(nil, 2, DirectCommitCommand(1, nil, false, 40, 70))
	if !errors.Is(err, ErrMalformedCommand) {
		t.Errorf("misrouted direct commit = %v, want ErrMalformedCommand", err)
	}
}

// prewriteWithCounters stages k1..k3 for transaction 40 with primary k2 and
// two counter deltas, so the delta holder (k1, first in key order) is not
// the primary.
func prewriteWithCounters(t *testing.T, s *kv.Store, c1, c2 []byte) {
	t.Helper()
	setAt(t, s, 10, c1, binary.BigEndian.AppendUint64(nil, 10))
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k3", "c"), put("k1", "a"), put("k2", "b")}, nil, nil,
			[]CounterDelta{{Key: c1, Delta: -4}, {Key: c2, Delta: 2}}, nil,
			[]byte("k2"), 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
}

// Counter deltas ride on exactly one lock of the partition, so they survive a
// resolver rolling keys forward one at a time and apply exactly once.
func TestDirectCountersApplyOnceWithTheirLock(t *testing.T) {
	for _, tc := range []struct {
		name  string
		calls [][]string
	}{
		{"one call", [][]string{{"k1", "k2", "k3"}}},
		{"key by key, holder last", [][]string{{"k2"}, {"k3"}, {"k1"}}},
		{"key by key, holder first", [][]string{{"k1"}, {"k2"}, {"k3"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := managedStore(t)
			c1, c2 := []byte("c1"), []byte("c2")
			prewriteWithCounters(t, s, c1, c2)
			holders := 0
			for _, l := range directLocks(t, s, 1) {
				if len(l.Counters) > 0 {
					holders++
				}
			}
			if holders != 1 {
				t.Fatalf("%d locks hold the deltas, want exactly 1", holders)
			}
			ts := uint64(101)
			commit := func(keys []string) {
				t.Helper()
				var bk [][]byte
				primary := false
				for _, k := range keys {
					bk = append(bk, []byte(k))
					primary = primary || k == "k2"
				}
				if err := s.UpdateAt(ts, func(x *kv.Txn) error {
					_, err := DirectCommit(x, 1, bk, primary, 40, 70)
					return err
				}); err != nil {
					t.Fatalf("commit %v: %v", keys, err)
				}
				ts++
			}
			for _, keys := range tc.calls {
				commit(keys)
			}
			// A retry of the whole primary partition after it committed.
			commit([]string{"k1", "k2", "k3"})
			if n := counterAt(t, s, c1); n != 6 {
				t.Errorf("c1 = %d, want 10-4 = 6", n)
			}
			if n := counterAt(t, s, c2); n != 2 {
				t.Errorf("c2 = %d, want 2", n)
			}
		})
	}
}

func TestDirectRollbackDiscardsCounters(t *testing.T) {
	s := managedStore(t)
	c1, c2 := []byte("c1"), []byte("c2")
	prewriteWithCounters(t, s, c1, c2)
	if err := s.UpdateAt(101, func(x *kv.Txn) error {
		return DirectRollback(x, 1, [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}, true, 40)
	}); err != nil {
		t.Fatal(err)
	}
	if n := counterAt(t, s, c1); n != 10 {
		t.Errorf("c1 = %d after rollback, want 10", n)
	}
	if n := counterAt(t, s, c2); n != 0 {
		t.Errorf("c2 = %d after rollback, want 0", n)
	}
}

func TestDirectPrewriteRefusesCountersWithoutMutations(t *testing.T) {
	s := managedStore(t)
	err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, nil, nil, nil, []CounterDelta{{Key: []byte("c"), Delta: 1}}, nil, []byte("p"), 40, 3000)
	})
	if !errors.Is(err, ErrMalformedCommand) {
		t.Errorf("counters with nothing to lock = %v, want ErrMalformedCommand", err)
	}
}

// The percolator resolve path must never commit a direct lock: it would
// record the decision and drop the lock while the staged row is lost.
func TestPercolatorResolveRefusesADirectLock(t *testing.T) {
	s := managedStore(t)
	k := []byte("k")
	if err := s.UpdateAt(100, func(x *kv.Txn) error {
		return DirectPrewrite(x, 1, []Mutation{put("k", "v")}, nil, nil, nil, nil, k, 40, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	err := s.UpdateAt(101, func(x *kv.Txn) error {
		return ApplyCommand(x, 1, ResolveCommand(1, k, 40, StatusCommitted, 70))
	})
	if !errors.Is(err, ErrMalformedCommand) {
		t.Errorf("percolator resolve of a direct lock = %v, want ErrMalformedCommand", err)
	}
	if got := directLocks(t, s, 1); len(got) != 1 || string(got["k"].Value) != "v" {
		t.Errorf("direct lock after the refused resolve = %+v", got)
	}
}

// A partition's prewrite larger than the bound is refused as a verdict,
// before anything is staged: its eventual commit batch must fit one Badger
// transaction, or the apply would have to split it.
func TestADirectPrewriteOverTheBoundIsRefusedWithNothingStaged(t *testing.T) {
	cases := map[string]struct {
		muts     []Mutation
		counters []CounterDelta
	}{
		"bytes": {muts: []Mutation{{Key: []byte("k"), Value: make([]byte, MaxDirectTxnBytes), Kind: KindPut}}},
		"entries": {muts: func() []Mutation {
			ms := make([]Mutation, MaxDirectTxnEntries+1)
			for i := range ms {
				ms[i] = Mutation{Key: binary.BigEndian.AppendUint32([]byte("k"), uint32(i)), Kind: KindDelete}
			}
			return ms
		}()},
		"counters": {
			muts: []Mutation{put("k", "v")},
			counters: func() []CounterDelta {
				cs := make([]CounterDelta, MaxDirectTxnEntries)
				for i := range cs {
					cs[i] = CounterDelta{Key: binary.BigEndian.AppendUint32([]byte("c"), uint32(i)), Delta: 1}
				}
				return cs
			}(),
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := managedStore(t)
			err := s.UpdateAt(100, func(x *kv.Txn) error {
				return DirectPrewrite(x, 1, c.muts, nil, nil, c.counters, nil, c.muts[0].Key, 40, 3000)
			})
			if !errors.Is(err, ErrTxnTooLarge) || !IsRejection(err) {
				t.Fatalf("oversized prewrite = %v, want ErrTxnTooLarge as a rejection", err)
			}
			if got := directLocks(t, s, 1); len(got) != 0 {
				t.Errorf("a refused prewrite left %d locks", len(got))
			}
		})
	}
}

// A vertex read covers every row the vertex owns on its partition: a delete
// prewritten after a concurrent edge create, property or label committed (or
// while one is prewritten) must conflict, or the delete would land and leave
// that row dangling.
func TestDirectPrewriteValidatesAVertexRead(t *testing.T) {
	const (
		pid   uint32 = 1
		vid   uint64 = 7
		other uint64 = 8
		label uint16 = 3
		fresh uint16 = 9 // a label with no cardinality counter yet
		et    uint16 = 2
		start uint64 = 40
	)
	stub := kv.VertexStubKey(pid, vid)
	// seed is the committed vertex the delete saw at its start.
	seed := func(t *testing.T) *kv.Store {
		s := managedStore(t)
		setAt(t, s, 10, stub, nil)
		setAt(t, s, 10, kv.LabelIndexKey(pid, label, vid), nil)
		setAt(t, s, 10, kv.LabelCardinalityKey(pid, label), binary.BigEndian.AppendUint64(nil, 1))
		setAt(t, s, 10, kv.VertexStubKey(pid, other), nil)
		return s
	}
	// del prewrites a vertex delete (a full read) or an ext-id move (a
	// labels-only read, writing a dictionary entry rather than the stub).
	del := func(s *kv.Store, at uint64, v kv.VertexRead) error {
		m := Mutation{Key: stub, Kind: KindDelete}
		if v.LabelsOnly {
			m = Mutation{Key: kv.ExtIDKey(pid, label, 5), Value: []byte("vid"), Kind: KindPut}
		}
		return s.UpdateAt(at, func(x *kv.Txn) error {
			return DirectPrewrite(x, pid, []Mutation{m}, nil, []kv.VertexRead{v}, nil, nil, m.Key, start, 3000)
		})
	}
	full := kv.VertexRead{PID: pid, VID: vid}
	labelsOnly := kv.VertexRead{PID: pid, VID: vid, LabelsOnly: true}

	newer := []struct {
		name       string
		key        []byte
		labelsOnly bool // a labels-only read conflicts on it too
	}{
		{"stub", stub, false},
		{"property", kv.VertexPropKey(pid, vid, 4), false},
		{"out-edge", kv.AdjOutKey(pid, vid, et, 99, 1), false},
		{"in-edge", kv.AdjInKey(pid, vid, et, 99, 1), false},
		{"label row", kv.LabelIndexKey(pid, label, vid), true},
	}
	for _, c := range newer {
		t.Run("newer "+c.name, func(t *testing.T) {
			s := seed(t)
			setAt(t, s, 50, c.key, []byte{})
			if err := del(s, 100, full); !errors.Is(err, ErrWriteConflict) {
				t.Errorf("full read: prewrite = %v, want ErrWriteConflict", err)
			}
			err := del(s, 101, labelsOnly)
			if c.labelsOnly && !errors.Is(err, ErrWriteConflict) {
				t.Errorf("labels-only read: prewrite = %v, want ErrWriteConflict", err)
			}
			if !c.labelsOnly && err != nil {
				t.Errorf("labels-only read: prewrite = %v, want it to ignore the %s", err, c.name)
			}
		})
	}

	locked := []struct {
		name       string
		key        []byte
		labelsOnly bool
	}{
		{"stub", stub, false},
		{"property", kv.VertexPropKey(pid, vid, 4), false},
		{"out-edge", kv.AdjOutKey(pid, vid, et, 99, 1), false},
		{"in-edge", kv.AdjInKey(pid, vid, et, 99, 1), false},
		{"counted label row", kv.LabelIndexKey(pid, label, vid), true},
		// Its counter lands only with its commit, so walking the counted
		// labels cannot find this lock.
		{"uncounted label row", kv.LabelIndexKey(pid, fresh, vid), true},
	}
	for _, c := range locked {
		t.Run("locked "+c.name, func(t *testing.T) {
			s := seed(t)
			// Another transaction (start 30) holds the row, validating the
			// stub as a dependent write would.
			if err := s.UpdateAt(90, func(x *kv.Txn) error {
				return DirectPrewrite(x, pid, []Mutation{{Key: c.key, Value: []byte{}, Kind: KindPut}},
					nil, nil, nil, nil, c.key, 30, 3000)
			}); err != nil {
				t.Fatal(err)
			}
			if err := del(s, 100, full); !errors.Is(err, ErrKeyLocked) {
				t.Errorf("full read: prewrite = %v, want ErrKeyLocked", err)
			}
			err := del(s, 101, labelsOnly)
			if c.labelsOnly && !errors.Is(err, ErrKeyLocked) {
				t.Errorf("labels-only read: prewrite = %v, want ErrKeyLocked", err)
			}
			if !c.labelsOnly && errors.Is(err, ErrKeyLocked) {
				t.Errorf("labels-only read: prewrite = %v, want it to ignore the %s", err, c.name)
			}
		})
	}

	t.Run("another vertex's rows", func(t *testing.T) {
		s := seed(t)
		setAt(t, s, 50, kv.VertexPropKey(pid, other, 4), []byte{})
		setAt(t, s, 50, kv.LabelIndexKey(pid, label, other), []byte{})
		if err := s.UpdateAt(90, func(x *kv.Txn) error {
			k := kv.AdjInKey(pid, other, et, vid, 1)
			return DirectPrewrite(x, pid, []Mutation{{Key: k, Value: []byte{}, Kind: KindPut}},
				nil, nil, nil, nil, k, 30, 3000)
		}); err != nil {
			t.Fatal(err)
		}
		if err := del(s, 100, full); err != nil {
			t.Errorf("prewrite = %v, want another vertex's rows ignored", err)
		}
		// Its own locks, from that first attempt, are not a conflict on a retry.
		if err := del(s, 101, full); err != nil {
			t.Errorf("a retried prewrite = %v, want its own locks ignored", err)
		}
	})

	t.Run("through the command", func(t *testing.T) {
		s := seed(t)
		setAt(t, s, 50, kv.AdjInKey(pid, vid, et, 99, 1), []byte{})
		err := s.UpdateAt(100, func(x *kv.Txn) error {
			return ApplyCommand(x, pid, DirectPrewriteCommand(pid, []Mutation{{Key: stub, Kind: KindDelete}},
				nil, []kv.VertexRead{full}, nil, nil,
				stub, start, 3000))
		})
		if !errors.Is(err, ErrWriteConflict) {
			t.Errorf("prewrite command = %v, want ErrWriteConflict", err)
		}
		if got := directLocks(t, s, pid); len(got) != 0 {
			t.Errorf("a rejected prewrite left locks: %v", got)
		}
	})
}

// Carried rows (a partition's catalog names) ride on the counters' lock and
// land, blind, with the commit that removes it; a rollback drops them.
func TestCarriedRowsLandWithTheCommit(t *testing.T) {
	const pid uint32 = 1
	name := append(kv.PartitionTagPrefix(pid, kv.TagStats), 0, 3, 1, 0, 7) // a catalog name row
	k1, k2 := []byte("\x00\x00\x00\x01\x04a"), []byte("\x00\x00\x00\x01\x04b")
	carried := []kv.Op{{Key: name, Val: []byte("Fresh")}}

	l := Lock{Primary: k1, StartTS: 7, Kind: KindPut, Direct: true, Value: []byte("v"),
		Counters: []CounterDelta{{Key: []byte("c"), Delta: 1}}, Carried: carried}
	if out, err := DecodeLock(l.Encode()); err != nil || len(out.Carried) != 1 ||
		!bytes.Equal(out.Carried[0].Key, name) || string(out.Carried[0].Val) != "Fresh" || len(out.Counters) != 1 {
		t.Fatalf("lock round-tripped to %+v, %v", out, err)
	}

	for _, bad := range [][]byte{
		append(kv.PartitionTagPrefix(2, kv.TagStats), 0, 3, 1, 0, 7), // another partition's
		kv.VertexStubKey(pid, 9),                                     // a graph row
	} {
		s := managedStore(t)
		err := s.UpdateAt(100, func(x *kv.Txn) error {
			return DirectPrewrite(x, pid, []Mutation{{Key: k1, Value: []byte("v"), Kind: KindPut}}, nil, nil, nil,
				[]kv.Op{{Key: bad, Val: []byte("x")}}, k1, 40, 3000)
		})
		if !errors.Is(err, ErrMalformedCommand) {
			t.Errorf("carrying %x = %v, want ErrMalformedCommand", bad, err)
		}
	}

	for _, commit := range []bool{true, false} {
		s := managedStore(t)
		if err := s.UpdateAt(100, func(x *kv.Txn) error {
			return ApplyCommand(x, pid, DirectPrewriteCommand(pid,
				[]Mutation{{Key: k1, Value: []byte("1"), Kind: KindPut}, {Key: k2, Value: []byte("2"), Kind: KindPut}},
				nil, nil, nil, carried, k1, 40, 3000))
		}); err != nil {
			t.Fatal(err)
		}
		if got := directLocks(t, s, pid); len(got[string(k1)].Carried) != 1 || len(got[string(k2)].Carried) != 0 {
			t.Fatalf("locks %+v: want the rows on the first key's lock alone", got)
		}
		if commit {
			if err := s.UpdateAt(101, func(x *kv.Txn) error {
				_, err := DirectCommit(x, pid, [][]byte{k1, k2}, true, 40, 70)
				return err
			}); err != nil {
				t.Fatal(err)
			}
		} else if err := s.UpdateAt(101, func(x *kv.Txn) error {
			return DirectRollback(x, pid, [][]byte{k1, k2}, true, 40)
		}); err != nil {
			t.Fatal(err)
		}
		var got []byte
		if err := s.ViewAt(0, func(x *kv.Txn) error {
			v, err := x.Get(name)
			if errors.Is(err, kv.ErrNotFound) {
				return nil
			}
			got = v
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if commit && string(got) != "Fresh" {
			t.Errorf("after the commit the name row = %q, want Fresh", got)
		}
		if !commit && got != nil {
			t.Errorf("after the rollback the name row = %q, want none", got)
		}
	}
}

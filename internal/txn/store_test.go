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

// A commit record can sit UNDER a rollback hole in the chain: a transaction
// aborts and its rollback record is written at start_ts (LOW), while a later
// transaction's commit lands ABOVE it at commit_ts (HIGH). The write-conflict
// check reads the NEWEST record and asks whether commitTS > our start. If the
// newest record is the LOW rollback, the check reads the wrong record and the
// HIGH commit beneath it goes unseen — a lost update.
func TestPrewriteSeesACommitBuriedUnderARollback(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	// T1 aborts: its rollback record sits at start_ts 100.
	if err := write(t, s, func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("k", "v1")}, k, 100, 3000); err != nil {
			return err
		}
		return RollbackKeys(x, 1, [][]byte{k}, 100)
	}); err != nil {
		t.Fatal(err)
	}
	// T2 commits at 500 — ABOVE the rollback's 100.
	if err := write(t, s, func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("k", "v2")}, k, 400, 3000); err != nil {
			return err
		}
		return CommitKeys(x, 1, [][]byte{k}, 400, 500)
	}); err != nil {
		t.Fatal(err)
	}
	// T3 started at 450, BEFORE T2's commit at 500. Its prewrite must
	// conflict: T2 committed under it. But the newest record is T1's
	// rollback at 100 — if the check reads only that, it passes and T3
	// overwrites T2.
	err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v3")}, k, 450, 3000)
	})
	if !errors.Is(err, ErrWriteConflict) {
		t.Errorf("prewrite over a commit buried under a rollback = %v, "+
			"want ErrWriteConflict — the commit went unseen", err)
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

// REGRESSION: committing a key whose transaction was ROLLED BACK must fail.
//
// CommitKeys read the lock and nothing else: no lock meant "already decided,
// one way or the other", and it skipped the key and reported success. The two
// cases are not interchangeable. Rolled forward by a resolver is done; rolled
// back is the transaction being dead, and saying "committed" to that is how a
// cross-partition transaction tears.
//
// The sequence is ordinary under a nemesis. A coordinator is stopped long
// enough for its primary lock to outlive its TTL, a resolver rolls the
// primary back — which is what MAKES that decision final — and the
// coordinator then wakes and commits. commit2PC treats the primary's commit
// as THE atomic decision point ("once it returns, the transaction is
// committed no matter what happens next") and rolls its secondaries forward
// on the strength of it. So the secondaries land and the primary does not.
func TestCommittingARolledBackTransactionFails(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	const startTS, commitTS = 100, 200

	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, startTS, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// A resolver decides the transaction is gone.
	if err := write(t, s, func(x *kv.Txn) error {
		return RollbackKeys(x, 1, [][]byte{k}, startTS)
	}); err != nil {
		t.Fatal(err)
	}
	// The coordinator wakes up and commits anyway.
	err := write(t, s, func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{k}, startTS, commitTS)
	})
	if err == nil {
		t.Error("committing a rolled-back transaction reported SUCCESS — " +
			"a 2PC coordinator takes that as the decision point and rolls its " +
			"secondaries forward, so the transaction tears")
	}
	// And it must not have resurrected the value.
	if _, found, gerr := get(t, s, "k", ^uint64(0)); gerr != nil || found {
		t.Errorf("after a refused commit: found %v, %v; want gone", found, gerr)
	}
}

// A commit that a resolver already rolled FORWARD is not an error: same
// transaction, same commit timestamp, already recorded. Re-asserting it would
// be the only thing to do and there is nothing to re-assert.
func TestCommittingAnAlreadyRolledForwardTransactionSucceeds(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	const startTS, commitTS = 100, 200

	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, startTS, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := write(t, s, func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{k}, startTS, commitTS)
	}); err != nil {
		t.Fatal(err)
	}
	// The coordinator's own commit arrives after the resolver's.
	if err := write(t, s, func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{k}, startTS, commitTS)
	}); err != nil {
		t.Errorf("re-committing an already-committed transaction: %v", err)
	}
	val, found, gerr := get(t, s, "k", ^uint64(0))
	if gerr != nil || !found || string(val) != "v1" {
		t.Errorf("after the second commit: %q,%v,%v; want v1", val, found, gerr)
	}
}

// REGRESSION: rolling back a key whose transaction already COMMITTED must not
// destroy the committed version.
//
// RollbackKeys deleted DataKey(start_ts) whenever no lock of another
// transaction was present — including when a commit record for that very
// start_ts already existed. The write record survives and still points at the
// version that has just been deleted, so the next read of that key fails with
// "has a commit record for start_ts N but no version". In the chaos harness
// that error is what stops a worker writing its balance snapshot at all.
func TestRollingBackACommittedTransactionIsRefused(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	const startTS, commitTS = 100, 200

	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, startTS, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := write(t, s, func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{k}, startTS, commitTS)
	}); err != nil {
		t.Fatal(err)
	}
	// A resolver that decided the other way arrives late.
	if err := write(t, s, func(x *kv.Txn) error {
		return RollbackKeys(x, 1, [][]byte{k}, startTS)
	}); err == nil {
		t.Error("rolling back a committed transaction reported success")
	}
	val, found, gerr := get(t, s, "k", ^uint64(0))
	if gerr != nil || !found || string(val) != "v1" {
		t.Errorf("after the refused rollback: %q,%v,%v; want v1 — the committed "+
			"version was destroyed while its commit record still points at it",
			val, found, gerr)
	}
}

// REGRESSION: prewriting a key whose transaction was already ROLLED BACK
// must not resurrect it.
//
// Prewrite's conflict checks ask "does someone else hold the key" and "did
// someone commit under us" — and neither sees a rollback. The lock is gone
// and a rollback record is not a commit, so both checks pass and the key is
// prewritten AGAIN at the same start_ts. The commit that then follows sees
// its own fresh lock and succeeds, committing a transaction that was
// already decided dead.
//
// This is the torn-transfer mechanism. In commit2PC the primary is
// prewritten first; if a resolver rolled it back past its TTL, phase 1a
// quietly re-stages it, phase 2 commits it, and the secondaries follow —
// the whole transaction lands on top of its own rollback record.
func TestPrewriteOverARollbackIsAConflict(t *testing.T) {
	s := testStore(t)
	k := []byte("k")
	const startTS = 100

	if err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, startTS, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// The coordinator dies; a resolver rolls the primary back.
	if err := write(t, s, func(x *kv.Txn) error {
		return RollbackKeys(x, 1, [][]byte{k}, startTS)
	}); err != nil {
		t.Fatal(err)
	}
	// The coordinator wakes and retries the same transaction.
	err := write(t, s, func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v1")}, k, startTS, 3000)
	})
	if err == nil {
		t.Error("prewriting over a rollback record succeeded — the transaction " +
			"is resurrected, and commit2PC will commit it over its own abort")
	}
	if !errors.Is(err, ErrAlreadyRolledBack) {
		t.Errorf("prewrite over a rollback = %v, want ErrAlreadyRolledBack", err)
	}
}

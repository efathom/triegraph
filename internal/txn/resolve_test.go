package txn

import (
	"errors"
	"testing"

	"triegraph/internal/kv"
)

func nowFor(ts uint64, offsetMillis uint64) uint64 { return (ts >> 18) + offsetMillis }

func checkPrimary(t *testing.T, s *kv.Store, primary string, startTS, now uint64) (Status, uint64) {
	t.Helper()
	var (
		st       Status
		commitTS uint64
	)
	if err := s.Update(func(x *kv.Txn) error {
		var err error
		st, commitTS, err = CheckPrimary(x, 1, []byte(primary), startTS, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return st, commitTS
}

func TestCheckPrimaryCommitted(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "p", "v", 100<<18, 200<<18)
	st, commitTS := checkPrimary(t, s, "p", 100<<18, nowFor(100<<18, 0))
	if st != StatusCommitted || commitTS != 200<<18 {
		t.Errorf("status = %v at %d, want committed at %d", st, commitTS, 200<<18)
	}
}

func TestCheckPrimaryRolledBack(t *testing.T) {
	s := testStore(t)
	start := uint64(100 << 18)
	if err := s.Update(func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("p", "v")}, []byte("p"), start, 3000); err != nil {
			return err
		}
		return RollbackKeys(x, 1, [][]byte{[]byte("p")}, start)
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := checkPrimary(t, s, "p", start, nowFor(start, 0)); st != StatusRolledBack {
		t.Errorf("status = %v, want rolled back", st)
	}
}

// A live lock within its TTL means the coordinator may still be working.
func TestCheckPrimaryPendingWhileTTLLives(t *testing.T) {
	s := testStore(t)
	start := uint64(100 << 18)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("p", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if st, _ := checkPrimary(t, s, "p", start, nowFor(start, 1000)); st != StatusPending {
		t.Errorf("status = %v at 1s into a 3s TTL, want pending", st)
	}
}

// Past the TTL the primary is rolled back — making the decision final
// before any secondary is touched.
func TestCheckPrimaryRollsBackAnExpiredLock(t *testing.T) {
	s := testStore(t)
	start := uint64(100 << 18)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("p", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	st, _ := checkPrimary(t, s, "p", start, nowFor(start, 5000))
	if st != StatusRolledBack {
		t.Fatalf("status = %v past the TTL, want rolled back", st)
	}
	// And it is DURABLE: a coordinator waking up must not be able to commit.
	//
	// It must also be TOLD. This assertion used to accept a silent skip —
	// CommitKeys returning nil having written nothing — and that was the
	// hole: commit2PC reads a successful primary commit as the point of no
	// return and rolls its secondaries forward, so "quietly did nothing"
	// and "committed" are the same answer to the caller and the transaction
	// tears.
	err := s.Update(func(x *kv.Txn) error {
		return CommitKeys(x, 1, [][]byte{[]byte("p")}, start, 900<<18)
	})
	if !errors.Is(err, ErrAlreadyRolledBack) {
		t.Errorf("committing after the rollback = %v, want ErrAlreadyRolledBack", err)
	}
	if st, _ := checkPrimary(t, s, "p", start, nowFor(start, 6000)); st != StatusRolledBack {
		t.Error("a coordinator committed a primary that had already been rolled back")
	}
}

// Roll-forward: a committed primary makes the secondary commit at the SAME
// timestamp.
func TestResolveRollsASecondaryForward(t *testing.T) {
	s := testStore(t)
	start, commit := uint64(100<<18), uint64(200<<18)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("sec", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	var l Lock
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		var ok bool
		var err error
		l, ok, err = ReadLock(x, 1, []byte("sec"))
		if !ok {
			t.Fatal("no lock on the secondary")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), l.StartTS, StatusCommitted, commit)
	}); err != nil {
		t.Fatal(err)
	}
	val, found, err := get(t, s, "sec", ^uint64(0))
	if err != nil || !found || string(val) != "v" {
		t.Errorf("after roll-forward: %q,%v,%v", val, found, err)
	}
	if _, ts, _, _ := latestWriteAt(t, s, "sec"); ts != commit {
		t.Errorf("secondary committed at %d, want the primary's %d", ts, commit)
	}
}

func TestResolveRollsASecondaryBack(t *testing.T) {
	s := testStore(t)
	start := uint64(100 << 18)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("sec", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	var l Lock
	_ = s.ViewAt(0, func(x *kv.Txn) error {
		l, _, _ = ReadLock(x, 1, []byte("sec"))
		return nil
	})
	if err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), l.StartTS, StatusRolledBack, 0)
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := get(t, s, "sec", ^uint64(0)); err != nil || found {
		t.Errorf("after roll-back: found %v, %v; want gone", found, err)
	}
}

func TestResolveRefusesAPendingTransaction(t *testing.T) {
	s := testStore(t)
	err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), 1, StatusPending, 0)
	})
	if !errors.Is(err, ErrStillPending) {
		t.Errorf("resolving a pending transaction = %v, want ErrStillPending", err)
	}
}

// Two resolvers (or a resolver racing the coordinator's own fire-and-forget
// secondary commit) can both reach the same in-doubt secondary. The second
// one to land must recognise the commit already happened and stand down —
// NOT error in a way the caller turns into a retry, and NOT write the value
// again. A resolve of an already-committed key is the double-apply the bank
// gate keeps measuring.
func TestResolvingAnAlreadyCommittedSecondaryIsIdempotent(t *testing.T) {
	s := testStore(t)
	start, commit := uint64(100<<18), uint64(200<<18)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("sec", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// First resolve: commits it.
	if err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), start, StatusCommitted, commit)
	}); err != nil {
		t.Fatal(err)
	}
	// Second resolve, the racer: must not error (the caller would retry
	// forever) and must not change the visible value.
	if err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), start, StatusCommitted, commit)
	}); err != nil {
		t.Errorf("re-resolving a committed secondary = %v, want nil (idempotent)", err)
	}
	val, found, err := get(t, s, "sec", ^uint64(0))
	if err != nil || !found || string(val) != "v" {
		t.Errorf("after the second resolve: %q,%v,%v — the value moved", val, found, err)
	}
}

// A read that resolves an in-doubt secondary forward must then SEE the value
// it just committed. The resolver commits at the primary's commit_ts, which
// is below the reader's read_ts, so the retrying read walks the write chain
// and must find it. If it instead walks past — reading the value that was
// current BEFORE this transaction — a transfer reads a stale base and the
// bank's total moves.
func TestAReadSeesTheSecondaryItJustResolved(t *testing.T) {
	s := testStore(t)
	start, commit := uint64(100<<18), uint64(200<<18)
	read := uint64(300 << 18) // after the commit
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("sec", "v")}, []byte("p"), start, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	// Resolve it forward (what a reader does on meeting the lock).
	if err := s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, 1, []byte("sec"), start, StatusCommitted, commit)
	}); err != nil {
		t.Fatal(err)
	}
	// The retrying read must now find the committed value.
	val, found, err := get(t, s, "sec", read)
	if err != nil || !found || string(val) != "v" {
		t.Errorf("read after resolving the secondary: %q,%v,%v — the value the "+
			"read itself committed is invisible to it", val, found, err)
	}
}

func latestWriteAt(t *testing.T, s *kv.Store, key string) (WriteRecord, uint64, bool, error) {
	t.Helper()
	var (
		w  WriteRecord
		ts uint64
		ok bool
	)
	err := s.ViewAt(0, func(x *kv.Txn) error {
		var err error
		w, ts, ok, err = LatestWrite(x, 1, []byte(key), ^uint64(0))
		return err
	})
	return w, ts, ok, err
}

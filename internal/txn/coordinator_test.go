package txn

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

// fakeTSO is PD's real oracle with persistence stubbed out.
//
// NOT a counter. Lock TTLs are measured from a timestamp's PHYSICAL
// component against the resolver's wall clock, so a fake that returns
// `counter << 18` makes every lock look decades expired — and any resolver
// then rolls back live transactions. That produced a torn-read failure that
// looked exactly like a protocol bug.
type fakeTSO struct{ inner *pd.TSO }

func newFakeTSO() *fakeTSO {
	return &fakeTSO{inner: pd.NewTSO(pd.SystemClock{}, time.Second, func(int64) error { return nil })}
}

func (f *fakeTSO) Timestamp(context.Context) (uint64, error) { return f.inner.Next() }

func oneShard([]byte) uint32 { return 1 }
func twoShards(k []byte) uint32 {
	if len(k) > 0 && k[0] >= 'm' {
		return 2
	}
	return 1
}

func newCoord(t *testing.T, route func([]byte) uint32) (*Coordinator, *fakeRouter) {
	t.Helper()
	r := newFakeRouter(t, route)
	return NewCoordinator(newFakeTSO(), r, 3000), r
}

func TestSinglePartitionCommitIsVisible(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set([]byte("a"), []byte("1"))
	tx.Set([]byte("b"), []byte("2"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	rd, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"a": "1", "b": "2"} {
		got, found, err := rd.Get(ctx, []byte(k))
		if err != nil || !found || string(got) != want {
			t.Errorf("%s = %q,%v,%v; want %q", k, got, found, err, want)
		}
	}
}

// A transaction reads its own writes before committing.
func TestTransactionReadsItsOwnWrites(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()
	tx, _ := c.Begin(ctx)
	tx.Set([]byte("a"), []byte("staged"))

	got, found, err := tx.Get(ctx, []byte("a"))
	if err != nil || !found || string(got) != "staged" {
		t.Errorf("own write = %q,%v,%v; want staged", got, found, err)
	}
}

// The snapshot is fixed at Begin.
func TestSnapshotIsFixedAtBegin(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()

	seed, _ := c.Begin(ctx)
	seed.Set([]byte("a"), []byte("v1"))
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	reader, _ := c.Begin(ctx)
	if got, _, _ := reader.Get(ctx, []byte("a")); string(got) != "v1" {
		t.Fatalf("reader starts at %q, want v1", got)
	}

	later, _ := c.Begin(ctx)
	later.Set([]byte("a"), []byte("v2"))
	if _, err := later.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if got, _, _ := reader.Get(ctx, []byte("a")); string(got) != "v1" {
		t.Errorf("reader now sees %q; its snapshot must not move", got)
	}
}

func TestCrossPartitionCommit(t *testing.T) {
	c, _ := newCoord(t, twoShards)
	ctx := context.Background()

	tx, _ := c.Begin(ctx)
	tx.Set([]byte("alpha"), []byte("1"))
	tx.Set([]byte("zulu"), []byte("2"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	rd, _ := c.Begin(ctx)
	for k, want := range map[string]string{"alpha": "1", "zulu": "2"} {
		got, found, err := rd.Get(ctx, []byte(k))
		if err != nil || !found || string(got) != want {
			t.Errorf("%s = %q,%v,%v; want %q", k, got, found, err, want)
		}
	}
}

// A write-write conflict aborts the loser; the winner survives intact.
func TestConcurrentWritersConflict(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()

	a, _ := c.Begin(ctx)
	b, _ := c.Begin(ctx)
	a.Set([]byte("k"), []byte("from-a"))
	b.Set([]byte("k"), []byte("from-b"))

	if _, err := a.Commit(ctx); err != nil {
		t.Fatalf("the first committer failed: %v", err)
	}
	_, err := b.Commit(ctx)
	if err == nil {
		t.Fatal("both writers committed the same key; this is a lost update")
	}
	if !errors.Is(err, ErrWriteConflict) && !errors.Is(err, ErrKeyLocked) {
		t.Errorf("loser's error = %v, want a conflict", err)
	}

	rd, _ := c.Begin(ctx)
	if got, _, _ := rd.Get(ctx, []byte("k")); string(got) != "from-a" {
		t.Errorf("key holds %q, want the winner's value", got)
	}
}

func TestCommitTimestampFollowsPrewrite(t *testing.T) {
	c, _ := newCoord(t, twoShards)
	ctx := context.Background()

	tx, _ := c.Begin(ctx)
	tx.Set([]byte("alpha"), []byte("1"))
	tx.Set([]byte("zulu"), []byte("2"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if commitTS <= tx.StartTS() {
		t.Errorf("commit_ts %d does not exceed start_ts %d", commitTS, tx.StartTS())
	}
}

// A coordinator that dies after committing the primary has COMMITTED, and a
// reader completes the secondary.
//
// Note what Commit returns: SUCCESS. Secondaries are roll-forward and
// deliberately not waited on, so a failure to reach them is invisible to the
// committer. The transaction is committed the moment the primary's record
// lands.
func TestCrashAfterPrimaryCommitStillCommits(t *testing.T) {
	c, r := newCoord(t, twoShards)
	ctx := context.Background()
	r.failCommitAfter = 1 // the primary succeeds, the secondary never lands

	tx, _ := c.Begin(ctx)
	tx.Set([]byte("alpha"), []byte("1"))
	tx.Set([]byte("zulu"), []byte("2"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit failed even though the primary landed: %v", err)
	}

	// The secondary is still locked. A reader must resolve it from the
	// primary and see both halves.
	r.mu.Lock()
	r.failCommitAfter = 0
	r.mu.Unlock()

	rd, _ := c.Begin(ctx)
	for k, want := range map[string]string{"alpha": "1", "zulu": "2"} {
		got, found, err := rd.Get(ctx, []byte(k))
		if err != nil || !found || string(got) != want {
			t.Errorf("after a mid-commit crash, %s = %q,%v,%v; want %q", k, got, found, err, want)
		}
	}
}

// A rollback that cannot route a key must report the failure, not skip
// the partition and return success: skipping leaves the locks held while
// claiming they were cleaned up.
func TestRollbackSurfacesRouteErrors(t *testing.T) {
	fr := newFakeRouter(t, oneShard)
	r := &routeFailRouter{fakeRouter: fr, err: errors.New("txn: no route for key")}
	c := NewCoordinator(newFakeTSO(), r, 3000)
	ctx := context.Background()

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set([]byte("a"), []byte("1"))
	if err := tx.Rollback(ctx); err == nil {
		t.Fatal("Rollback returned nil while routing every key failed — " +
			"the locks are still held and nobody was told")
	}
}

type routeFailRouter struct {
	*fakeRouter
	err error
}

func (r *routeFailRouter) RouteKey(context.Context, []byte) (uint32, error) {
	return 0, r.err
}

func TestEmptyCommitIsANoop(t *testing.T) {
	c, r := newCoord(t, oneShard)
	tx, _ := c.Begin(context.Background())
	if _, err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.commitCount() != 0 {
		t.Errorf("an empty transaction performed %d commits", r.commitCount())
	}
}

// THE conservation bug's home ground. commit2PC treats the primary's commit
// as the point of no return: "once it returns, the transaction is committed
// no matter what happens next," and the secondaries are rolled forward on
// the strength of it — deliberately not waited on.
//
// Under a nemesis the primary's commit can FAIL after the decision was
// forced the other way: the coordinator is paused past its TTL, a resolver
// rolls the primary back, the coordinator wakes, and its commit is refused
// with ErrAlreadyRolledBack. That is an abort, and Commit must say so.
//
// If it instead reports that refusal as a commit — or leaves the
// secondaries to be rolled forward by a resolver that reads the primary
// AFTER the refusal — the secondaries land while the primary does not: a
// torn transfer, and the bank's total changes.
func TestPrimaryCommitRefusedAfterTtlRollbackIsAnAbort(t *testing.T) {
	c, r := newCoord(t, twoShards)
	ctx := context.Background()

	tx, _ := c.Begin(ctx)
	tx.Set([]byte("alpha"), []byte("1")) // primary (partition 1)
	tx.Set([]byte("zulu"), []byte("2"))  // secondary (partition 2)

	// Prewrite both, so the locks exist; do NOT commit yet. Drive it by
	// hand so the resolver can act between prewrite and commit.
	if err := c.prewriteResolving(ctx, 1, []Mutation{put("alpha", "1")}, []byte("alpha"), tx.StartTS()); err != nil {
		t.Fatal(err)
	}
	if err := c.prewriteResolving(ctx, 2, []Mutation{put("zulu", "2")}, []byte("alpha"), tx.StartTS()); err != nil {
		t.Fatal(err)
	}

	// The coordinator is now "paused past its TTL". A reader resolves the
	// in-doubt primary and rolls it back, making the abort final.
	var primaryLock Lock
	if err := r.s.ViewAt(0, func(x *kv.Txn) error {
		var ok bool
		var err error
		primaryLock, ok, err = ReadLock(x, 1, []byte("alpha"))
		if !ok {
			t.Fatal("no lock on the primary")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	farFuture := (tx.StartTS() >> 18) + 60_000 // well past the 3s TTL
	if st, err := r.Resolve(ctx, []byte("alpha"), primaryLock, farFuture); err != nil {
		t.Fatalf("resolver: %v", err)
	} else if st != StatusRolledBack {
		t.Fatalf("primary resolved to %v, want rolled back", st)
	}

	// The coordinator wakes and runs phase 2 against the rolled-back
	// primary. commit2PC must surface the refusal as an abort, and the
	// secondary must NOT be rolled forward.
	_, err := tx.commit2PC(ctx, []uint32{1, 2}, map[uint32][]Mutation{
		1: {put("alpha", "1")},
		2: {put("zulu", "2")},
	})

	if err == nil {
		t.Error("commit2PC reported success for a primary that was rolled " +
			"back past its TTL — the transfer is now torn: the coordinator " +
			"believes it committed, and any resolver reading the primary " +
			"will roll the secondary forward into a transaction that aborted")
	}

	// Let the fire-and-forget secondary goroutines settle. commit2PC does
	// not wait on them, so this is the only way to see what they wrote.
	r.waitForQuiet(t)

	// Whatever commit2PC returned, the truth is in the store: a committed
	// secondary beside a rolled-back primary is a torn transaction.
	rd, _ := c.Begin(ctx)
	if _, found, gerr := rd.Get(ctx, []byte("zulu")); gerr == nil && found {
		t.Error("the secondary committed while its primary was rolled back — torn")
	}
}

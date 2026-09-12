package txn

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// onCall reads both doctors and reports how many are on call.
func onCall(ctx context.Context, tx *Txn, t *testing.T) int {
	t.Helper()
	n := 0
	for _, d := range []string{"alice", "bob"} {
		v, found, err := tx.Get(ctx, []byte(d))
		if err != nil {
			t.Fatalf("read %s: %v", d, err)
		}
		if found && string(v) == "on" {
			n++
		}
	}
	return n
}

func seedBothOnCall(ctx context.Context, t *testing.T, c *Coordinator) {
	t.Helper()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set([]byte("alice"), []byte("on"))
	tx.Set([]byte("bob"), []byte("on"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// WRITE SKEW — the documented anomaly (ADR-5), reproduced deterministically.
//
// Two transactions each read both doctors, each see the other is on call,
// and each take themselves off. Their write sets are disjoint, so nothing
// conflicts and both commit. The invariant both verified is now false.
//
// This is snapshot isolation behaving correctly. A version of this test that
// passed by PREVENTING the anomaly would be testing a system we did not
// build, and would hide the fact that callers needing this invariant must
// use an explicit conflict key.
func TestWriteSkewIsPossible(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()
	seedBothOnCall(ctx, t, c)

	a, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if got := onCall(ctx, a, t); got != 2 {
		t.Fatalf("A sees %d on call, want 2", got)
	}
	if got := onCall(ctx, b, t); got != 2 {
		t.Fatalf("B sees %d on call, want 2", got)
	}

	a.Set([]byte("alice"), []byte("off"))
	b.Set([]byte("bob"), []byte("off"))

	if _, err := a.Commit(ctx); err != nil {
		t.Fatalf("A failed to commit: %v", err)
	}
	if _, err := b.Commit(ctx); err != nil {
		t.Fatalf("B failed to commit — write skew is the DOCUMENTED anomaly "+
			"(ADR-5) and must be reachable: %v", err)
	}

	final, _ := c.Begin(ctx)
	if got := onCall(ctx, final, t); got != 0 {
		t.Fatalf("%d doctors on call; write skew should have left 0", got)
	}
	t.Log("write skew reproduced: both transactions committed, nobody is on call")
}

// The escape hatch a caller needs until FOR UPDATE exists: route both
// writers through one shared conflict key and the skew becomes an ordinary
// write-write conflict.
func TestWriteSkewIsPreventableWithAConflictKey(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()
	seedBothOnCall(ctx, t, c)

	a, _ := c.Begin(ctx)
	b, _ := c.Begin(ctx)
	_ = onCall(ctx, a, t)
	_ = onCall(ctx, b, t)

	a.Set([]byte("alice"), []byte("off"))
	a.Set([]byte("__oncall_guard"), []byte("1"))
	b.Set([]byte("bob"), []byte("off"))
	b.Set([]byte("__oncall_guard"), []byte("1"))

	if _, err := a.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Commit(ctx); err == nil {
		t.Error("both committed despite a shared conflict key")
	}

	final, _ := c.Begin(ctx)
	if got := onCall(ctx, final, t); got != 1 {
		t.Errorf("%d on call, want 1 — the conflict key should have stopped the second", got)
	}
}

// NOT PERMITTED: a dirty read.
func TestNoDirtyRead(t *testing.T) {
	c, r := newCoord(t, oneShard)
	ctx := context.Background()
	seedBothOnCall(ctx, t, c)

	writer, _ := c.Begin(ctx)
	// Prewrite without committing: the lock and version exist, the commit
	// record does not.
	if err := r.Prewrite(ctx, 1,
		[]Mutation{{Key: []byte("alice"), Value: []byte("DIRTY"), Kind: KindPut}},
		[]byte("alice"), writer.StartTS(), 60_000); err != nil {
		t.Fatal(err)
	}

	reader, _ := c.Begin(ctx)
	// The reader waits on a live lock for as long as its context allows
	// -- up to the holder's 60 s TTL here, which is the point of the
	// wait and not the point of this test. Bound it.
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	v, found, err := reader.Get(rctx, []byte("alice"))
	if err != nil {
		// Blocking on the pending lock is acceptable — returning the
		// uncommitted VALUE is not.
		t.Logf("reader blocked on the pending lock: %v", err)
		return
	}
	if found && string(v) == "DIRTY" {
		t.Fatal("a reader saw an uncommitted value")
	}
}

// NOT PERMITTED: a lost update. Two writers to the SAME key — one must lose.
func TestNoLostUpdate(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()

	const writers = 8
	var (
		mu        sync.Mutex
		succeeded int
	)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tx, err := c.Begin(ctx)
			if err != nil {
				return
			}
			if _, _, err := tx.Get(ctx, []byte("counter")); err != nil {
				_ = tx.Rollback(ctx)
				return
			}
			tx.Set([]byte("counter"), []byte{byte(i)})
			if _, err := tx.Commit(ctx); err == nil {
				mu.Lock()
				succeeded++
				mu.Unlock()
			} else if !errors.Is(err, ErrWriteConflict) && !errors.Is(err, ErrKeyLocked) {
				t.Errorf("writer %d failed with a non-conflict error: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	if succeeded == 0 {
		t.Fatal("every writer failed; the test proved nothing")
	}
	if succeeded == writers {
		t.Fatalf("all %d writers committed the same key — updates were lost", writers)
	}
	t.Logf("%d of %d writers committed; the rest lost the conflict", succeeded, writers)
}

// NOT PERMITTED: a non-repeatable read.
func TestReadsAreRepeatable(t *testing.T) {
	c, _ := newCoord(t, oneShard)
	ctx := context.Background()
	seedBothOnCall(ctx, t, c)

	reader, _ := c.Begin(ctx)
	first, _, err := reader.Get(ctx, []byte("alice"))
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 5; i++ {
		w, _ := c.Begin(ctx)
		w.Set([]byte("alice"), []byte("churn"))
		if _, err := w.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	second, _, err := reader.Get(ctx, []byte("alice"))
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Errorf("a repeated read returned %q then %q", first, second)
	}
}

// NOT PERMITTED across partitions: a reader never sees half a transaction.
//
// This test found three bugs: write-path lock resolution, prewriting the
// primary first, and a fake TSO whose physical component was a counter —
// which made every lock look expired to the resolver's wall clock and let
// it roll back live transactions.
func TestCrossPartitionCommitIsAtomicToReaders(t *testing.T) {
	c, _ := newCoord(t, twoShards)
	ctx := context.Background()

	const rounds = 30
	stop := make(chan struct{})
	var torn, reads int
	var mu sync.Mutex

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			rd, err := c.Begin(ctx)
			if err != nil {
				continue
			}
			a, aok, aerr := rd.Get(ctx, []byte("alpha"))
			b, bok, berr := rd.Get(ctx, []byte("zulu"))
			if aerr != nil || berr != nil {
				continue
			}
			mu.Lock()
			reads++
			// Both halves of a round carry the same marker byte. Two
			// different markers means a reader saw half a transaction.
			if aok && bok && a[0] != b[0] {
				torn++
			}
			mu.Unlock()
		}
	}()

	for i := 0; i < rounds; i++ {
		// Retry on conflict, because a client must. Secondary commits are
		// asynchronous, so a tight loop over the same keys can reach the
		// next prewrite while the previous round's secondary lock is still
		// live. That is the documented behaviour — the lock resolves and
		// the retry proceeds — not a failure of atomicity, which is what
		// this test is actually measuring.
		var committed bool
		for attempt := 0; attempt < 20 && !committed; attempt++ {
			tx, err := c.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tx.Set([]byte("alpha"), []byte{byte(i)})
			tx.Set([]byte("zulu"), []byte{byte(i)})
			if _, err := tx.Commit(ctx); err == nil {
				committed = true
			} else if !errors.Is(err, ErrWriteConflict) && !errors.Is(err, ErrKeyLocked) {
				t.Fatalf("round %d: %v", i, err)
			}
		}
		if !committed {
			t.Fatalf("round %d never committed", i)
		}
	}
	close(stop)
	wg.Wait()

	if reads == 0 {
		t.Fatal("no reads ran; the test proved nothing")
	}
	if torn > 0 {
		t.Errorf("%d of %d reads saw half a cross-partition transaction", torn, reads)
	}
}

// A reader that meets a live lock waits it out rather than giving up: the
// holder's TTL bounds the wait, and the first Resolve past it decides the
// holder. It used to stop after eight attempts -- about 360 ms -- and
// report the key still locked, against a 10 s TTL.
func TestAReaderWaitsOutALockRatherThanGivingUp(t *testing.T) {
	c, r := newCoord(t, oneShard)
	ctx := context.Background()
	seedBothOnCall(ctx, t, c)

	writer, _ := c.Begin(ctx)
	// A holder that will never decide, with a 1 s TTL: longer than the
	// old eight attempts, well inside a test's patience.
	if err := r.Prewrite(ctx, 1,
		[]Mutation{{Key: []byte("alice"), Value: []byte("DIRTY"), Kind: KindPut}},
		[]byte("alice"), writer.StartTS(), 1_000); err != nil {
		t.Fatal(err)
	}

	reader, _ := c.Begin(ctx)
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	v, found, err := reader.Get(rctx, []byte("alice"))
	if err != nil {
		t.Fatalf("the reader gave up on a lock that expires in 1 s: %v", err)
	}
	if !found || string(v) == "DIRTY" {
		t.Fatalf("after the holder's TTL the reader got %q (found=%v), want the committed value", v, found)
	}
	if took := time.Since(start); took < 500*time.Millisecond {
		t.Errorf("the reader answered in %s, before the holder's TTL could have elapsed", took)
	}
}

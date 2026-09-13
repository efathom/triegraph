package txn

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// A commit refused because a merge moved its key is RE-ROUTED and retried,
// not dropped: the decision lands on the key's new owner, the old owner is
// left with no lock and no record, and a fresh reader sees both halves.
//
// This is what makes the seal a safe fence. #52 refused to fence commits
// because a refused commit was dropped and half a transfer was lost; the
// refusal now carries the route to the half's new home.
func TestCommitReroutesAMovedPrimaryOntoTheNewOwner(t *testing.T) {
	a, b := []byte("a"), []byte("b")
	var routeA atomic.Uint32
	routeA.Store(2) // key a starts on partition 2, the soon-to-be donor
	r := newFakeRouter(t, func(k []byte) uint32 {
		if bytes.Equal(k, a) {
			return routeA.Load()
		}
		return 3
	})
	r.moved = map[uint32]bool{2: true}
	r.onRefuse = func(pid uint32) {
		if pid == 2 {
			routeA.Store(1) // the merge's directory refresh catches up
		}
	}
	c := NewCoordinator(newFakeTSO(), r, 3000)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startTS := tx.StartTS()
	tx.Set(a, []byte("A"))
	tx.Set(b, []byte("B"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("commit after the move: %v", err)
	}

	rec, ts, found, err := r.record(1, a)
	if err != nil || !found || rec.StartTS != startTS || ts != commitTS {
		t.Fatalf("primary's record on the new owner = %+v,%d,%v,%v; want start %d at %d",
			rec, ts, found, err, startTS, commitTS)
	}
	if _, ok, err := r.lock(2, a); err != nil || ok {
		t.Fatalf("the old owner still holds the key: lock=%v err=%v", ok, err)
	}

	rd, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"a": "A", "b": "B"} {
		got, ok, err := rd.Get(ctx, []byte(k))
		if err != nil || !ok || string(got) != want {
			t.Errorf("%s = %q,%v,%v; want %q", k, got, ok, err, want)
		}
	}
}

// The same for the single-partition path: a prewrite refused for a moved
// key re-routes, both steps land on the new owner, and the commit is
// visible.
func TestPrewriteReroutesAMovedOnePCPartition(t *testing.T) {
	a := []byte("a")
	var route atomic.Uint32
	route.Store(2)
	r := newFakeRouter(t, func([]byte) uint32 { return route.Load() })
	r.moved = map[uint32]bool{2: true}
	r.onRefuse = func(pid uint32) {
		if pid == 2 {
			route.Store(1)
		}
	}
	c := NewCoordinator(newFakeTSO(), r, 3000)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startTS := tx.StartTS()
	tx.Set(a, []byte("A"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("commit after the move: %v", err)
	}
	if rec, ts, found, err := r.record(1, a); err != nil || !found || rec.StartTS != startTS || ts != commitTS {
		t.Fatalf("record on the new owner = %+v,%d,%v,%v; want start %d at %d",
			rec, ts, found, err, startTS, commitTS)
	}
	if _, ok, err := r.lock(2, a); err != nil || ok {
		t.Fatalf("the old owner still holds the key: lock=%v err=%v", ok, err)
	}
}

// A read refused because the routed partition is a merged-away donor is
// retried, not returned as an error — and it reads the new owner's value,
// never the pre-merge donor's. A lost update arrives exactly here: the
// transfer reads a stale base and writes it back.
func TestReadReroutesAwayFromAMovedKey(t *testing.T) {
	a := []byte("a")
	var route atomic.Uint32
	route.Store(1)
	r := newFakeRouter(t, func([]byte) uint32 { return route.Load() })
	c := NewCoordinator(newFakeTSO(), r, 3000)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startTS := tx.StartTS()
	tx.Set(a, []byte("new"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// The key moves to partition 2 and its old home refuses reads: the
	// state after a merge that PD has applied but a reader's route has not.
	route.Store(2)
	r.moved = map[uint32]bool{2: true}
	r.onRefuse = func(pid uint32) {
		if pid == 2 {
			route.Store(1)
		}
	}

	rd, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rd.StartTS() <= startTS {
		t.Fatalf("reader's snapshot %d is not above the writer's start %d", rd.StartTS(), startTS)
	}
	got, found, err := rd.Get(ctx, a)
	if err != nil {
		t.Fatalf("read after the move: %v", err)
	}
	if !found || string(got) != "new" {
		t.Fatalf("read = %q,%v; want the value committed at %d", got, found, commitTS)
	}
}

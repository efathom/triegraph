package clustertest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// Two direct transactions whose reads and writes cross partitions, driven
// step by step: one is held at a chosen point of its commit while the other
// runs to the end, so their prewrites interleave the way a coordinator on
// another node could make them.

// holdRouter passes steps through to a real router, but stops once at a
// chosen point -- after the first prewrite returns, or before the first
// commit, when every prewrite has applied -- until released.
type holdRouter struct {
	txn.DirectRouter
	beforeCommit bool
	once         sync.Once
	held         chan struct{}
	release      chan struct{}
}

func newHold(r txn.DirectRouter, beforeCommit bool) *holdRouter {
	return &holdRouter{DirectRouter: r, beforeCommit: beforeCommit,
		held: make(chan struct{}), release: make(chan struct{})}
}

func (h *holdRouter) stop() {
	h.once.Do(func() {
		close(h.held)
		<-h.release
	})
}

func (h *holdRouter) DirectPrewrite(ctx context.Context, pid uint32, muts []txn.Mutation, reads [][]byte,
	vertices []kv.VertexRead, counters []txn.CounterDelta, carried []kv.Op, primary []byte, startTS, ttl uint64) error {
	err := h.DirectRouter.DirectPrewrite(ctx, pid, muts, reads, vertices, counters, carried, primary, startTS, ttl)
	if !h.beforeCommit {
		h.stop()
	}
	return err
}

func (h *holdRouter) DirectCommit(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) error {
	if h.beforeCommit {
		h.stop()
	}
	return h.DirectRouter.DirectCommit(ctx, pid, keys, primary, startTS, commitTS)
}

// crossing runs held to its hold point, then other to the end, then held
// on, and returns both commits' errors. A holdRouter that never reaches its
// hold point (its transaction failed first) releases at once.
func crossing(t *testing.T, d *directCluster, beforeCommit bool,
	held, other func(*txn.DirectTxn)) (heldErr, otherErr error) {
	t.Helper()
	ctx := testCtx(t)
	h := newHold(d.r, beforeCommit)
	hc := txn.NewDirectCoordinator(d.p.Client(), h, 10_000)
	ht, err := hc.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ot, err := d.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	held(ht)
	other(ot)
	done := make(chan error, 1)
	go func() {
		_, err := ht.Commit(ctx)
		done <- err
	}()
	select {
	case <-h.held:
	case err := <-done: // failed before its hold point
		_, oerr := ot.Commit(ctx)
		return err, oerr
	}
	_, otherErr = ot.Commit(ctx)
	close(h.release)
	return <-done, otherErr
}

// One id given to vertices on two partitions by two transactions, each
// reading the other partition's dictionary entry: never both commit.
func TestM5CrossingExternalIDsDoNotBothCommit(t *testing.T) {
	const label, id = 3, 8
	for _, beforeCommit := range []bool{false, true} {
		for _, heldFirst := range []string{"t1", "t2"} {
			t.Run(fmt.Sprintf("hold=%s/beforeCommit=%v", heldFirst, beforeCommit), func(t *testing.T) {
				d := startDirectCluster(t)
				ext1, ext2 := kv.ExtIDKey(1, label, id), kv.ExtIDKey(2, label, id)
				// t1 moves id 8 onto a partition-2 vertex; it also writes on
				// partition 1, so its primary is there.
				t1 := func(x *txn.DirectTxn) {
					x.Put(1, kv.VertexPropKey(1, d.v1, 9), []byte("x"))
					x.Put(2, ext2, []byte("v2"))
					x.RecordRead(1, ext1)
				}
				// t2 creates a partition-1 vertex with id 8.
				t2 := func(x *txn.DirectTxn) {
					x.Put(1, ext1, []byte("v1"))
					x.RecordRead(2, ext2)
				}
				held, other := t1, t2
				if heldFirst == "t2" {
					held, other = t2, t1
				}
				herr, oerr := crossing(t, d, beforeCommit, held, other)
				if herr == nil && oerr == nil {
					t.Fatal("both transactions gave id 8 away and committed")
				}
				for _, err := range []error{herr, oerr} {
					if err != nil && !errors.Is(err, txn.ErrConflict) {
						t.Errorf("a refused commit = %v, want ErrConflict", err)
					}
				}
			})
		}
	}
}

// A vertex delete and an edge created onto it, both prewritten before
// either commits (or one held after its first prewrite): exactly one
// commits, whichever is held.
func TestM5ConcurrentDeleteAndEdgeCreateDoNotBothCommit(t *testing.T) {
	const et = 2
	for _, beforeCommit := range []bool{false, true} {
		for _, heldFirst := range []string{"delete", "edge"} {
			t.Run(fmt.Sprintf("hold=%s/beforeCommit=%v", heldFirst, beforeCommit), func(t *testing.T) {
				d := startDirectCluster(t)
				u, v := d.v1, d.v2
				ctx := testCtx(t)
				seed, err := d.coord.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				seed.Put(1, kv.VertexStubKey(1, u), nil)
				seed.Put(2, kv.VertexStubKey(2, v), nil)
				if _, err := seed.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				del := func(x *txn.DirectTxn) {
					x.Delete(2, kv.VertexStubKey(2, v))
					x.RecordVertex(2, v, false)
				}
				edge := func(x *txn.DirectTxn) {
					x.Put(1, kv.AdjOutKey(1, u, et, v, 1), nil)
					x.Put(2, kv.AdjInKey(2, v, et, u, 1), nil)
					x.RecordRead(1, kv.VertexStubKey(1, u))
					x.RecordRead(2, kv.VertexStubKey(2, v))
				}
				held, other := del, edge
				if heldFirst == "edge" {
					held, other = edge, del
				}
				herr, oerr := crossing(t, d, beforeCommit, held, other)
				if (herr == nil) == (oerr == nil) {
					t.Fatalf("held = %v, other = %v: want exactly one to commit", herr, oerr)
				}
				for _, err := range []error{herr, oerr} {
					if err != nil && !errors.Is(err, txn.ErrConflict) {
						t.Errorf("a refused commit = %v, want ErrConflict", err)
					}
				}
				ts := d.ts(t)
				_, stub := d.readAt(t, 2, ts, kv.VertexStubKey(2, v))
				_, in := d.readAt(t, 2, ts, kv.AdjInKey(2, v, et, u, 1))
				_, out := d.readAt(t, 1, ts, kv.AdjOutKey(1, u, et, v, 1))
				if stub != in || in != out {
					t.Errorf("stub %v, in-half %v, out-half %v: a half-edge or a dangling edge", stub, in, out)
				}
			})
		}
	}
}

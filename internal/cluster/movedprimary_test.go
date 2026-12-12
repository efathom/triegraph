package cluster

import (
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// A split moves a decided transaction's record to the child with the
// vertex its primary belongs to. The parent then holds no lock and no
// record, which read as "rolled back" -- and rolled back the secondaries
// of a transaction that had committed. Every step that names a key must be
// refused by a partition that no longer owns it, so the resolver and the
// coordinator go and ask the one that does.

// committedThenSplit commits a direct transaction on vertex 60 of
// partition 1 and then splits 60 away to partition 2.
func committedThenSplit(t *testing.T) (n *Node, r *TxnRouter, primary []byte, start, commitTS uint64) {
	t.Helper()
	n = openManagedNode(t)
	seedVertices(t, n, 1, 10, 60)
	ctx := directCtx(t)
	r = &TxnRouter{Node: n}
	primary = kv.VertexStubKey(1, 60)
	start = mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(primary, "v"), nil, nil, nil, nil, primary, start, 200); err != nil {
		t.Fatal(err)
	}
	commitTS = mint(t, n, 1)
	if err := r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatal(err)
	}
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the child to lead", func() bool { return n.LeaderID(2) != 0 })
	f := counterFrom(max(rawNewestTS(t, n, 1), rawNewestTS(t, n, 2)))
	n.tsFn.Store(&f)
	return n, r, primary, start, commitTS
}

func TestAPrimaryThatMovedIsNotReportedRolledBack(t *testing.T) {
	n, r, primary, start, commitTS := committedThenSplit(t)
	ctx := directCtx(t)
	l := txn.Lock{Primary: primary, StartTS: start, TTLMillis: 200}
	now := uint64(time.Now().UnixMilli())

	if st, _, err := r.checkPrimary(ctx, 1, l, now); !errors.Is(err, txn.ErrMoved) {
		t.Errorf("checkPrimary on the old owner = %v, %v; want txn.ErrMoved", st, err)
	}
	st, ts, err := r.checkPrimary(ctx, 2, l, now)
	if err != nil || st != txn.StatusCommitted || ts != commitTS {
		t.Errorf("checkPrimary on the new owner = %v at %d, %v; want committed at %d", st, ts, err, commitTS)
	}
	// The read-back is a step of its own, after the command: a split may
	// apply between the two, and it must not read the parent's emptiness
	// as a decision either.
	if st, _, err := n.primaryStatus(1, primary, start); !errors.Is(err, txn.ErrMoved) {
		t.Errorf("primaryStatus on the old owner = %v, %v; want txn.ErrMoved", st, err)
	}
	if st, ts, err := n.primaryStatus(2, primary, start); err != nil || st != txn.StatusCommitted || ts != commitTS {
		t.Errorf("primaryStatus on the new owner = %v at %d, %v; want committed at %d", st, ts, err, commitTS)
	}
}

func TestADirectStepNamingAMovedKeyIsRefusedAsMoved(t *testing.T) {
	_, r, primary, start, commitTS := committedThenSplit(t)
	ctx := directCtx(t)
	keys := [][]byte{primary}
	if err := r.DirectCommit(ctx, 1, keys, true, start, commitTS); !errors.Is(err, txn.ErrMoved) {
		t.Errorf("a retried commit on the old owner = %v, want txn.ErrMoved", err)
	}
	if err := r.DirectRollback(ctx, 1, keys, true, start); !errors.Is(err, txn.ErrMoved) {
		t.Errorf("a rollback on the old owner = %v, want txn.ErrMoved", err)
	}
	for name, reads := range map[string]struct {
		keys     [][]byte
		vertices []kv.VertexRead
	}{
		"key":    {keys: keys},
		"vertex": {vertices: []kv.VertexRead{{VID: 60}}},
	} {
		err := r.DirectPrewrite(ctx, 1, nil, reads.keys, reads.vertices, nil, nil, primary, start, 200)
		if !errors.Is(err, txn.ErrMoved) {
			t.Errorf("a read-only prewrite of a moved %s = %v, want txn.ErrMoved", name, err)
		}
	}
	if err := r.DirectCommit(ctx, 2, keys, true, start, commitTS); err != nil {
		t.Errorf("a retried commit on the new owner = %v, want it found committed", err)
	}
}

// The Percolator keyspace shares the CHECK_PRIMARY root.
func TestAPercolatorPrimaryThatMovedIsNotReportedRolledBack(t *testing.T) {
	n := openManagedNode(t)
	seedVertices(t, n, 1, 10, 60)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 60)
	start := mint(t, n, 1)
	if err := r.Prewrite(ctx, 1, putMut(k, "v"), k, start, 200); err != nil {
		t.Fatal(err)
	}
	commitTS := mint(t, n, 1)
	if err := r.Commit(ctx, 1, [][]byte{k}, start, commitTS); err != nil {
		t.Fatal(err)
	}
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	l := txn.Lock{Primary: k, StartTS: start, TTLMillis: 200}
	f := counterFrom(rawNewestTS(t, n, 1))
	n.tsFn.Store(&f)
	if st, _, err := r.checkPrimary(ctx, 1, l, uint64(time.Now().UnixMilli())); !errors.Is(err, txn.ErrMoved) {
		t.Errorf("checkPrimary on the old owner = %v, %v; want txn.ErrMoved", st, err)
	}
}

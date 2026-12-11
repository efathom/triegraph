package cluster

import (
	"bytes"
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// A coordinator that died before deciding leaves locks behind, and the
// readers that would resolve them may never come. The partition's leader
// does, so a Node.Write to a locked row -- which retries a held lock for
// as long as its caller lets it -- is not held off for good.
func TestTheLeaderResolvesExpiredLocksNobodyReads(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore, c.CloseInterval = StoreMode(true), 20*time.Millisecond
	})
	seedVertices(t, n, 1, 10)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 10)
	// The node's counter starts at the epoch, so the TTL is long past.
	if err := r.DirectPrewrite(directCtx(t), 1, putMut(k, "v"), nil, nil, nil, nil, k, mint(t, n, 1), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.Write(ctx, 1, func(x *kv.Txn) error { return x.Set(k, []byte("w")) }); err != nil {
		t.Errorf("a write to the locked row = %v, want it through once the lock is resolved", err)
	}
	if held := n.HeldLocks(1); len(held) != 0 {
		t.Errorf("locks still held: %+v", held)
	}
}

// Finishing a transaction's locks on a partition is one command: a vertex
// whose rows are released one at a time is, in between, a vertex a split
// may move with some of its locks left behind.
func TestATransactionsLocksAreResolvedTogether(t *testing.T) {
	n := openManagedNode(t)
	seedVertices(t, n, 1, 10, 11)
	r := &TxnRouter{Node: n}
	k, k2 := kv.VertexStubKey(1, 10), kv.VertexStubKey(1, 11)
	start := mint(t, n, 1)
	muts := append(putMut(k, "v"), putMut(k2, "w")...)
	if err := r.DirectPrewrite(directCtx(t), 1, muts, nil, nil, nil, nil, k, start, 1); err != nil {
		t.Fatal(err)
	}
	var alone int
	n.OnApply(func(ApplyEvent) {
		if n.locks.count(1) == 1 {
			alone++
		}
	})
	if err := n.Settle(directCtx(t), 1, start); err != nil {
		t.Fatal(err)
	}
	if held := n.HeldLocks(1); len(held) != 0 || alone != 0 {
		t.Errorf("locks still held: %+v; released one at a time: %v", held, alone != 0)
	}
}

func TestAnExternalIDLockHoldsItsVertexInPlace(t *testing.T) {
	n := openManagedNode(t)
	seedVertices(t, n, 1, 10, 60)
	r := &TxnRouter{Node: n}
	ext := kv.ExtIDKey(1, 7, 1234)
	muts := putMut(ext, string(bytes.Join([][]byte{{0, 0, 0, 0, 0, 0, 0}, {60}}, nil)))
	if err := r.DirectPrewrite(directCtx(t), 1, muts, nil, nil, nil, nil, ext, mint(t, n, 1), 60_000); err != nil {
		t.Fatal(err)
	}
	if !n.locks.inRange(1, 50, 100) {
		t.Error("a split at 50 may move vertex 60, whose external-id entry is locked")
	}
	if n.locks.inRange(1, 70, 100) {
		t.Error("a split at 70 is refused for a lock on vertex 60's external-id entry")
	}
}

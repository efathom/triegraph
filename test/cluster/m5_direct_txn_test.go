package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// M5-1 direct-mode transactions on a real 3-node, 2-partition cluster: the
// coordinator commits across partitions all or nothing, and a reader held
// up by an abandoned transaction's lock resolves it from the primary.

type directCluster struct {
	c      *Cluster
	p      *PDCluster
	r      *cluster.TxnRouter
	coord  *txn.DirectCoordinator
	v1, v2 uint64 // a vertex in partition 1 and one in partition 2
}

func startDirectCluster(t *testing.T) *directCluster {
	t.Helper()
	const parts = 2
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, parts, WithManagedStore(), WithPD(p))
	r := &cluster.TxnRouter{Node: c.Node(1), PD: p.Client()}
	return &directCluster{
		c: c, p: p, r: r,
		coord: txn.NewDirectCoordinator(p.Client(), r, 10_000),
		v1:    ShardBounds(0, parts).Lo + 10,
		v2:    ShardBounds(1, parts).Lo + 10,
	}
}

func (d *directCluster) ts(t *testing.T) uint64 {
	t.Helper()
	ts, err := d.p.Client().Timestamp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

// readAt settles pid at ts on node 1 and reads key there.
func (d *directCluster) readAt(t *testing.T, pid uint32, ts uint64, key []byte) (string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := d.c.Node(1)
	if err := n.Settle(ctx, pid, ts); err != nil {
		t.Fatalf("settle partition %d at %d: %v", pid, ts, err)
	}
	var (
		val   []byte
		found bool
	)
	if err := n.ReadAt(ts, pid, func(x *kv.Txn) error {
		v, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		val, found = v, err == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return string(val), found
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestACrossPartitionTransactionIsAllOrNothing(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	vertex := kv.VertexStubKey(1, d.v1)
	out := kv.AdjOutKey(1, d.v1, 7, d.v2, 0)
	in := kv.AdjInKey(2, d.v2, 7, d.v1, 0)

	tx, err := d.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(1, vertex, []byte("v"))
	tx.Put(1, out, []byte("o"))
	tx.Put(2, in, []byte("i"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rows := []struct {
		pid uint32
		key []byte
		val string
	}{{1, vertex, "v"}, {1, out, "o"}, {2, in, "i"}}
	for _, row := range rows {
		if v, ok := d.readAt(t, row.pid, commitTS-1, row.key); ok {
			t.Errorf("partition %d: %x = %q at commitTS-1, want absent", row.pid, row.key, v)
		}
		if v, ok := d.readAt(t, row.pid, commitTS, row.key); !ok || v != row.val {
			t.Errorf("partition %d: %x = %q (found %v) at commitTS, want %q", row.pid, row.key, v, ok, row.val)
		}
	}
	for _, pid := range []uint32{1, 2} {
		if held := d.c.Node(1).HeldLocks(pid); len(held) != 0 {
			t.Errorf("partition %d still holds %+v after the commit", pid, held)
		}
	}
}

func TestAnExpiredLockIsRolledBackByTheReaderItBlocks(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	k := kv.VertexStubKey(1, d.v1)

	tx, err := d.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(1, k, []byte("old"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// A coordinator that prewrites and is never heard from again.
	start := d.ts(t)
	muts := []txn.Mutation{{Key: k, Value: []byte("new"), Kind: txn.KindPut}}
	if err := d.r.DirectPrewrite(ctx, 1, muts, nil, nil, nil, nil, k, start, 200); err != nil {
		t.Fatalf("prewrite: %v", err)
	}

	read := d.ts(t)
	if v, ok := d.readAt(t, 1, read, k); !ok || v != "old" {
		t.Errorf("%x = %q (found %v) after resolution, want the old value", k, v, ok)
	}
	if held := d.c.Node(1).HeldLocks(1); len(held) != 0 {
		t.Errorf("partition 1 still holds %+v after settle", held)
	}
	st, _, err := d.r.Status(ctx, k, start)
	if err != nil {
		t.Fatal(err)
	}
	if st != txn.StatusRolledBack {
		t.Errorf("the abandoned transaction's status is %v, want rolled back", st)
	}
}

func TestASecondaryIsRolledForwardFromItsCommittedPrimary(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary := kv.VertexStubKey(1, d.v1)
	secondary := kv.AdjInKey(2, d.v2, 7, d.v1, 0)

	// A coordinator that commits its primary and dies before the secondary.
	start := d.ts(t)
	if err := d.r.DirectPrewrite(ctx, 1,
		[]txn.Mutation{{Key: primary, Value: []byte("p"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, 200); err != nil {
		t.Fatalf("prewrite primary: %v", err)
	}
	if err := d.r.DirectPrewrite(ctx, 2,
		[]txn.Mutation{{Key: secondary, Value: []byte("s"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, 200); err != nil {
		t.Fatalf("prewrite secondary: %v", err)
	}
	commitTS := d.ts(t)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatalf("commit primary: %v", err)
	}

	if v, ok := d.readAt(t, 2, d.ts(t), secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) after settle, want it rolled forward", v, ok)
	}
	if v, ok := d.readAt(t, 2, commitTS, secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) at the recorded commitTS, want it there", v, ok)
	}
	if _, ok := d.readAt(t, 2, commitTS-1, secondary); ok {
		t.Errorf("secondary visible at commitTS-1, want it at commitTS exactly")
	}
	if held := d.c.Node(1).HeldLocks(2); len(held) != 0 {
		t.Errorf("partition 2 still holds %+v after settle", held)
	}
}

// prewriteAcross stages a transaction with its primary in partition 1 and a
// secondary in partition 2, and abandons it.
func (d *directCluster) prewriteAcross(t *testing.T, ttl uint64) (primary, secondary []byte, start uint64) {
	t.Helper()
	ctx := testCtx(t)
	primary = kv.VertexStubKey(1, d.v1)
	secondary = kv.AdjInKey(2, d.v2, 7, d.v1, 0)
	start = d.ts(t)
	if err := d.r.DirectPrewrite(ctx, 1,
		[]txn.Mutation{{Key: primary, Value: []byte("p"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, ttl); err != nil {
		t.Fatalf("prewrite primary: %v", err)
	}
	if err := d.r.DirectPrewrite(ctx, 2,
		[]txn.Mutation{{Key: secondary, Value: []byte("s"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, ttl); err != nil {
		t.Fatalf("prewrite secondary: %v", err)
	}
	return primary, secondary, start
}

func TestAnExpiredSecondaryWithAnUndecidedPrimaryElsewhereIsRolledBack(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, secondary, start := d.prewriteAcross(t, 200)

	if v, ok := d.readAt(t, 2, d.ts(t), secondary); ok {
		t.Errorf("secondary = %q after settle, want the abandoned write rolled back", v)
	}
	st, _, err := d.r.Status(ctx, primary, start)
	if err != nil {
		t.Fatal(err)
	}
	if st != txn.StatusRolledBack {
		t.Errorf("status = %v, want rolled back: the reader decides it at the primary", st)
	}
	for _, pid := range []uint32{1, 2} {
		if held := d.c.Node(1).HeldLocks(pid); len(held) != 0 {
			t.Errorf("partition %d still holds %+v", pid, held)
		}
	}
}

func TestACommittedPrimaryRollsItsSecondaryForwardBeforeTheTTL(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, secondary, start := d.prewriteAcross(t, 60_000)
	commitTS := d.ts(t)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatalf("commit primary: %v", err)
	}

	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := d.c.Node(1).Settle(sctx, 2, d.ts(t)); err != nil {
		t.Fatalf("Settle behind a live secondary whose primary committed: %v", err)
	}
	if v, ok := d.readAt(t, 2, commitTS, secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) at commitTS, want it rolled forward", v, ok)
	}
}

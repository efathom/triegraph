package clustertest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// txnCluster brings up a 3-node store cluster and a 3-node PD, bootstrapped
// so the directory can route.
func txnCluster(t *testing.T, parts int) (*Cluster, *PDCluster, *txn.Coordinator) {
	t.Helper()
	c := Start(t, 3, parts)
	p := StartPD(t, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	return c, p, c.Coordinator(t, p)
}

// bootstrapFor builds the PD bootstrap request, using the SAME ShardBounds
// the harness gave the stores.
func bootstrapFor(parts int) *rpc.BootstrapRequest {
	return bootstrapWithLearners(parts, nil)
}

// bootstrapWithLearners seeds the directory with non-voting replicas as
// well as voters.
//
// It has to be explicit here because this harness has no PD heartbeat
// loop: the directory comes from Bootstrap, not from stores reporting
// their own ConfState, so a learner nobody names in the request is one
// the run driver will never route to.
func bootstrapWithLearners(parts int, learners []uint64) *rpc.BootstrapRequest {
	ranges := make([]kv.VIDRange, parts)
	for i := range ranges {
		ranges[i] = ShardBounds(i, parts)
	}
	return bootstrapRanges(ranges, learners)
}

// bootstrapRanges is bootstrapWithLearners with explicit partition ranges,
// for a cluster started with WithRanges.
func bootstrapRanges(ranges []kv.VIDRange, learners []uint64) *rpc.BootstrapRequest {
	req := &rpc.BootstrapRequest{}
	stores := append([]uint64{1, 2, 3}, learners...)
	for _, id := range stores {
		req.Stores = append(req.Stores, &rpc.StorePb{
			Id: id, Addr: fmt.Sprintf("node-%d", id),
		})
	}
	for i, r := range ranges {
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id: uint32(i + 1), Voters: []uint64{1, 2, 3},
			Learners: append([]uint64(nil), learners...),
			RangeLo:  r.Lo, RangeHi: r.Hi,
		})
	}
	return req
}

// key builds a transactional user key owned by a vertex, so PD can route it.
func key(vid uint64) []byte { return kv.VertexStubKey(1, vid) }

// GATE (a): a single-partition transaction commits and is readable, with
// timestamps from PD.
func TestTxnCommitsAgainstARealCluster(t *testing.T) {
	_, _, c := txnCluster(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set(key(1), []byte("v1"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if commitTS <= tx.StartTS() {
		t.Errorf("commit_ts %d does not exceed start_ts %d", commitTS, tx.StartTS())
	}

	rd, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := rd.Get(ctx, key(1))
	if err != nil || !found || string(got) != "v1" {
		t.Errorf("read = %q,%v,%v; want v1", got, found, err)
	}
}

// GATE (b): a transaction spanning two real partitions is atomic. Two Raft
// groups, two logs, one decision.
func TestCrossPartitionTxnIsAtomic(t *testing.T) {
	_, _, c := txnCluster(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	a := key(ShardBounds(0, 2).Lo + 1)
	b := key(ShardBounds(1, 2).Lo + 1)

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set(a, []byte("A"))
	tx.Set(b, []byte("B"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	rd, _ := c.Begin(ctx)
	for name, k := range map[string][]byte{"a": a, "b": b} {
		got, found, err := rd.Get(ctx, k)
		if err != nil || !found {
			t.Errorf("%s: %q,%v,%v", name, got, found, err)
		}
	}
}

// GATE (c): timestamps come from PD and order transactions globally, across
// a PD leader failure.
//
// This is the TSO's first real consumer. M2-3 built and tested it; nothing
// took a timestamp from it until now.
func TestTransactionsOrderAcrossPDFailover(t *testing.T) {
	_, p, c := txnCluster(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var prev uint64
	commitN := func(n int, tag string) {
		t.Helper()
		for i := 0; i < n; i++ {
			tx, err := c.Begin(ctx)
			if err != nil {
				continue
			}
			tx.Set(key(uint64(i)+1), []byte(tag))
			ts, err := tx.Commit(ctx)
			if err != nil {
				continue
			}
			if ts <= prev {
				t.Fatalf("commit_ts %d did not exceed the previous %d — the oracle rewound", ts, prev)
			}
			prev = ts
		}
	}

	commitN(20, "before")
	before := prev
	if before == 0 {
		t.Fatal("nothing committed before the failover")
	}

	old := p.LeaderID()
	p.Kill(old)
	Eventually(t, "a new PD leader", func() bool {
		id := p.LeaderID()
		return id != 0 && id != old
	})

	commitN(20, "after")
	if prev <= before {
		t.Fatalf("no transaction committed after the PD failover")
	}
}

// GATE (d): a dead coordinator is recovered by a different one.
//
// The whole claim of "coordinators are stateless" (spec §7.3).
func TestAnotherCoordinatorResolvesADeadOne(t *testing.T) {
	cl, p, _ := txnCluster(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	a := key(ShardBounds(0, 2).Lo + 1)
	b := key(ShardBounds(1, 2).Lo + 1)
	leader := cl.Leader(1)
	router := &cluster.TxnRouter{Node: leader, PD: p.Client()}

	// Stage a cross-partition transaction by hand and commit ONLY the
	// primary — exactly the state a coordinator that died in phase 2 leaves.
	startTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pidA, err := router.RouteKey(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	pidB, err := router.RouteKey(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if pidA == pidB {
		t.Fatalf("both keys routed to partition %d; the test needs two", pidA)
	}
	if err := router.Prewrite(ctx, pidA,
		[]txn.Mutation{{Key: a, Value: []byte("A"), Kind: txn.KindPut}}, a, startTS, 60_000); err != nil {
		t.Fatal(err)
	}
	if err := router.Prewrite(ctx, pidB,
		[]txn.Mutation{{Key: b, Value: []byte("B"), Kind: txn.KindPut}}, a, startTS, 60_000); err != nil {
		t.Fatal(err)
	}
	commitTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Commit(ctx, pidA, [][]byte{a}, startTS, commitTS); err != nil {
		t.Fatal(err)
	}
	// The coordinator "dies" here: the secondary is still locked.

	// A DIFFERENT coordinator reads it and must see both halves.
	fresh := txn.NewCoordinator(p.Client(), router, 10_000)
	rd, err := fresh.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, k := range map[string][]byte{"primary": a, "secondary": b} {
		got, found, err := rd.Get(ctx, k)
		if err != nil || !found {
			t.Errorf("%s = %q,%v,%v; a committed transaction must be fully visible",
				name, got, found, err)
		}
	}
}

// GATE (e): concurrent writers to one key, on a real cluster. One wins.
func TestConcurrentWritersOnARealCluster(t *testing.T) {
	_, _, c := txnCluster(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const writers = 6

	// Every transaction takes its snapshot BEFORE any of them commits.
	//
	// Beginning inside the racing goroutines does not work here: Begin is an
	// RPC to PD, so writer n's snapshot is taken after writer n-1 has
	// already committed, and six transactions execute serially. Six serial
	// commits are not a lost update — they are just six writes — and the
	// test would pass or fail on RPC latency rather than on isolation.
	txs := make([]*txn.Txn, writers)
	for i := range txs {
		tx, err := c.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		tx.Set(key(42), []byte(fmt.Sprintf("w%d", i)))
		txs[i] = tx
	}

	var mu sync.Mutex
	var won int
	var wg sync.WaitGroup
	for i, tx := range txs {
		wg.Add(1)
		go func(i int, tx *txn.Txn) {
			defer wg.Done()
			if _, err := tx.Commit(ctx); err == nil {
				mu.Lock()
				won++
				mu.Unlock()
			} else if !errors.Is(err, txn.ErrWriteConflict) && !errors.Is(err, txn.ErrKeyLocked) {
				t.Errorf("writer %d: unexpected error %v", i, err)
			}
		}(i, tx)
	}
	wg.Wait()

	if won == 0 {
		t.Fatal("every writer failed")
	}
	if won == writers {
		t.Errorf("all %d writers committed the same key — updates were lost", writers)
	}
}

package pd

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

func clientFor(t *testing.T, n *Node) *Client {
	t.Helper()
	c, err := NewClient(n.cfg.Peers, ClientOptions{LeaseSize: 128, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// Timestamps come out increasing, and the client is not RPCing for each one.
func TestClientTimestampsAreMonotonicAndBatched(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var prev uint64
	for i := 0; i < 1_000; i++ {
		ts, err := c.Timestamp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("timestamp %d did not exceed %d", ts, prev)
		}
		prev = ts
	}
	// 1000 timestamps from 128-wide leases is 8 RPCs, not 1000.
	if got := c.leaseRPCs(); got > 20 {
		t.Errorf("%d TSO RPCs for 1000 timestamps; the lease cache is not working", got)
	}
}

func TestClientFindsTheLeader(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.knownLeader() == 0 {
		t.Error("the client did not record which node answered")
	}
}

func TestDirectoryIsCachedAndRefreshable(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	d1, err := c.Directory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before := c.directoryRPCs()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() != before {
		t.Error("a second Directory() call went to the network; it must serve from cache")
	}
	if _, err := c.RefreshDirectory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() == before {
		t.Error("RefreshDirectory did not go to the network")
	}
	if len(d1.Partitions) == 0 {
		t.Error("the cached directory is empty")
	}
}

// A dead PD must produce an error, not a hang.
func TestClientFailsWhenNoPDAnswers(t *testing.T) {
	c, err := NewClient(map[uint64]string{1: "127.0.0.1:1"}, ClientOptions{Timeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.Directory(ctx); err == nil {
		t.Error("an unreachable PD returned success")
	}
}

func bootstrapReq() *rpc.BootstrapRequest {
	return &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}
}

// REGRESSION: two timestamps taken one after the other by the SAME caller
// must increase, however many other callers are competing for the lease.
//
// Timestamp released c.mu around the lease RPC, so every caller that arrived
// with the batch exhausted fetched a window of its own and then installed it
// over whatever another caller had already installed. The windows are
// disjoint — the oracle is correctly serialised — so nothing was ever issued
// twice, and that is why this went unnoticed: what breaks is ORDER. A caller
// serving from a window installed at 200 can be rewound to a window starting
// at 100 by a slower caller that leased earlier, and then hands out
// timestamps below ones already issued.
//
// Below a start_ts already handed out is the damaging case. Prewrite's
// conflict check asks whether the key was committed AFTER our start_ts, so a
// commit that lands with a LOWER timestamp than a live transaction's snapshot
// is invisible to both the read and the check, and the transaction overwrites
// it while reporting success. Measured in test/cluster: 72 transactions
// reported success and the counter they incremented read 71.
//
// Program order inside one goroutine is the only ordering a test can assert
// without a global clock, and it is enough: these two calls are strictly
// ordered, so the second timestamp must be the larger one.
func TestConcurrentCallersNeverSeeTimeGoBackwards(t *testing.T) {
	n := singlePD(t)
	// A small lease means frequent refills, and a refill is when callers
	// collide. With the default 10k window a short test never refills at all.
	c, err := NewClient(n.cfg.Peers, ClientOptions{LeaseSize: 64, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const callers = 8
	var wg sync.WaitGroup
	bad := make([]string, callers)
	for g := 0; g < callers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				first, err := c.Timestamp(ctx)
				if err != nil {
					bad[g] = err.Error()
					return
				}
				second, err := c.Timestamp(ctx)
				if err != nil {
					bad[g] = err.Error()
					return
				}
				if second <= first {
					bad[g] = fmt.Sprintf(
						"TIME WENT BACKWARDS: one caller took %d and then %d — "+
							"a timestamp was issued at or below one already handed out",
						first, second)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	for _, b := range bad {
		if b != "" {
			t.Fatal(b)
		}
	}
}

// REGRESSION: concurrent callers must share ONE refill, not race to fetch a
// window each and overwrite one another's.
//
// Timestamp released c.mu around the lease RPC. Every caller that arrived
// with the batch exhausted therefore fetched a window of its own and then
// installed it over whatever another caller had already installed: all but
// one window is thrown away, and the discarded ones may have been partly
// handed out. The oracle serialises correctly, so nothing is issued twice —
// what is lost is the batching the lease exists for, and, when a slower
// caller installs an older window over a newer one, the ORDER.
//
// The lease-RPC count is the direct measure: one window's worth of
// timestamps should cost one RPC no matter how many goroutines are asking.
func TestConcurrentCallersShareOneLease(t *testing.T) {
	n := singlePD(t)
	const (
		lease   = 64
		callers = 8
		each    = 400
	)
	c, err := NewClient(n.cfg.Peers, ClientOptions{LeaseSize: lease, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	var failed atomic.Value
	for g := 0; g < callers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := c.Timestamp(ctx); err != nil {
					failed.Store(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if err, _ := failed.Load().(error); err != nil {
		t.Fatal(err)
	}

	ideal := callers * each / lease
	got := c.leaseRPCs()
	t.Logf("%d timestamps over %d-wide leases: %d RPCs, ideal %d",
		callers*each, lease, got, ideal)
	// Generous: a handful of extra refills is ordinary raciness at a window
	// boundary. An RPC per CALLER per boundary is the bug.
	if got > uint64(2*ideal) {
		t.Errorf("%d lease RPCs for %d timestamps, ideal %d — callers are "+
			"fetching a window each at every refill and discarding all but one",
			got, callers*each, ideal)
	}
}

// GATE: the directory refreshes on its own.
//
// This is the regression test for the defect that made a split invisible.
// Directory() cached its first answer for the life of the client and only
// RefreshDirectory went to the network — and nothing in production called
// RefreshDirectory, so a client that started before a split routed against
// the pre-split map forever. The query path then answered from the
// partitions it still knew about and reported success, which is the exact
// short-but-successful result this milestone is written against.
func TestDirectoryRefreshesAfterItsTTL(t *testing.T) {
	n := singlePD(t)
	c, err := NewClient(n.cfg.Peers, ClientOptions{
		Timeout: 5 * time.Second, DirectoryTTL: 50 * time.Millisecond,
		DirectoryRetryInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	before := c.directoryRPCs()
	// Inside the TTL: still cached, because a network round trip per query
	// would put PD on the hot path of every request.
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() != before {
		t.Error("a read inside the TTL went to the network")
	}

	time.Sleep(80 * time.Millisecond)
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	// The refresh is asynchronous — the caller is answered from the copy it
	// already has — so it lands shortly after, not during the call.
	deadline := time.Now().Add(5 * time.Second)
	for c.directoryRPCs() == before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if c.directoryRPCs() == before {
		t.Fatal("the directory was never re-read: a split would stay invisible forever")
	}
}

// GATE: an unreachable PD must not put a sweep on the read path.
//
// This is the regression test for the defect that aborted a 30-minute nemesis
// run before it checked a single invariant. Directory is called once per key
// by TxnRouter.RouteKey, and refreshing synchronously meant every one of a
// 128-key read paid a full sweep of the PD cluster — Timeout per node — once
// the cached copy went stale and PD stopped answering. Six workers all failed
// to produce a balance snapshot inside a sixty-second budget.
//
// While a usable copy is held, routing answers from it and the refresh
// happens in the background.
func TestAnUnreachablePDDoesNotBlockRouting(t *testing.T) {
	n := singlePD(t)
	c, err := NewClient(n.cfg.Peers, ClientOptions{
		// A timeout long enough that even ONE synchronous sweep would blow
		// the budget asserted below.
		Timeout:                5 * time.Second,
		DirectoryTTL:           10 * time.Millisecond,
		DirectoryRetryInterval: 50 * time.Millisecond,
		MaxDirectoryAge:        time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}

	// PD goes away, and the cached copy goes stale.
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)

	// What a balance read does: one Directory call per account, in sequence.
	const keys = 128
	start := time.Now()
	for i := 0; i < keys; i++ {
		d, err := c.Directory(ctx)
		if err != nil {
			t.Fatalf("routing key %d failed with a usable directory in hand: %v", i, err)
		}
		if len(d.Partitions) == 0 {
			t.Fatalf("routing key %d got an empty directory", i)
		}
	}
	elapsed := time.Since(start)
	// Generous: even one synchronous 5s sweep would fail this, and the
	// previous behaviour would have taken many minutes.
	if elapsed > 3*time.Second {
		t.Fatalf("%d routing lookups against an unreachable PD took %v — "+
			"the refresh is on the caller's critical path", keys, elapsed)
	}
	t.Logf("%d lookups against a dead PD in %v", keys, elapsed)
}

// An explicit invalidation must be honoured on the next read, without
// waiting out the TTL. This is what a write refused for being out of range
// triggers, and the retry that follows has to see the corrected map.
func TestInvalidateDirectoryForcesTheNextRead(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	before := c.directoryRPCs()
	c.InvalidateDirectory()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() == before {
		t.Error("InvalidateDirectory did not force the next read to the network")
	}
	// And the invalidation is spent: the refreshed copy is cached again.
	after := c.directoryRPCs()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() != after {
		t.Error("the invalidation was sticky; every read now goes to the network")
	}
}

// A PD that has gone away must not fail queries that route perfectly well
// from the copy already in hand — up to MaxDirectoryAge, past which an
// answer computed from this map can no longer be vouched for.
func TestDirectoryIsServedStaleWhilePDIsBrieflyUnreachable(t *testing.T) {
	n := singlePD(t)
	c, err := NewClient(n.cfg.Peers, ClientOptions{
		Timeout:      300 * time.Millisecond,
		DirectoryTTL: time.Millisecond,
		// Long enough that the stale copy is still inside it.
		MaxDirectoryAge: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}

	// PD goes away. The TTL has already expired, so this read must attempt a
	// refresh, fail, and fall back rather than fail the caller.
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	d, err := c.Directory(ctx)
	if err != nil {
		t.Fatalf("an unreachable PD failed a read that the cache could answer: %v", err)
	}
	if len(d.Partitions) == 0 {
		t.Error("the fallback returned an empty directory")
	}
}

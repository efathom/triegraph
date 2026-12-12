package server

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/hlc"
	"triegraph/internal/rpc"
)

// countingSettle records how often each partition was settled, and at
// which timestamp. When gate is set, each call holds until the test closes
// it, so every concurrent caller for that partition arrives while the
// first call is still in flight.
type countingSettle struct {
	mu    sync.Mutex
	calls map[uint32]int
	ts    map[uint32]uint64
	fail  map[uint32]error
	gate  chan struct{}
}

func (c *countingSettle) settle(_ context.Context, pid uint32, ts uint64) error {
	c.mu.Lock()
	c.calls[pid]++
	c.ts[pid] = ts
	err := c.fail[pid]
	c.mu.Unlock()
	if c.gate != nil {
		<-c.gate
	}
	return err
}

// waiters is how many callers joined pid's settle instead of starting one.
func (s *settler) waiters(pid uint32) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.calls[pid]; ok {
		return c.waiters
	}
	return 0
}

func TestEachPartitionIsSettledOncePerQuery(t *testing.T) {
	boom := errors.New("partition 3 has no quorum")
	c := &countingSettle{calls: map[uint32]int{}, ts: map[uint32]uint64{},
		fail: map[uint32]error{3: boom}, gate: make(chan struct{})}
	s := newSettler(77, c.settle)

	var (
		wg     sync.WaitGroup
		failed atomic.Int32
	)
	for range 20 {
		for _, pid := range []uint32{1, 2, 3} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := s.once(context.Background(), pid)
				switch {
				case pid == 3 && !errors.Is(err, boom):
					t.Errorf("partition 3: %v, want every caller to get the failed settle", err)
				case pid == 3:
					failed.Add(1)
				case err != nil:
					t.Errorf("partition %d: %v", pid, err)
				}
			}()
		}
	}
	// Release the settles only once every other caller has joined one
	// while it was still in flight: 19 waiters on each partition's.
	for _, pid := range []uint32{1, 2, 3} {
		for s.waiters(pid) < 19 {
			runtime.Gosched()
		}
	}
	close(c.gate)
	wg.Wait()
	// Again, after every first call has finished: still settled, still
	// failed, no second call.
	for _, pid := range []uint32{1, 2, 3} {
		if err := s.once(context.Background(), pid); (err != nil) != (pid == 3) {
			t.Errorf("partition %d on a later touch: %v", pid, err)
		}
	}
	for _, pid := range []uint32{1, 2, 3} {
		if c.calls[pid] != 1 || c.ts[pid] != 77 {
			t.Errorf("partition %d settled %d times at %d, want once at the read timestamp 77",
				pid, c.calls[pid], c.ts[pid])
		}
	}
	if failed.Load() != 20 {
		t.Errorf("%d of 20 callers for partition 3 saw its failure", failed.Load())
	}
}

func TestAnUnmanagedQuerySettlesNothing(t *testing.T) {
	c := &countingSettle{calls: map[uint32]int{}, ts: map[uint32]uint64{}}
	s := newSettler(0, c.settle)
	if err := s.once(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if len(c.calls) != 0 {
		t.Errorf("settled %v on a read at latest", c.calls)
	}
}

// A settle held back past the read gate's limit fails with an error that
// says so, and that a caller can recognise to retry.
func TestASettleOutlastingTheReadGateIsARetryableTimeout(t *testing.T) {
	s := newSettler(77, func(ctx context.Context, _ uint32, _ uint64) error {
		<-ctx.Done()
		return ctx.Err()
	})
	s.budget = 30 * time.Millisecond
	err := s.once(context.Background(), 4)
	if !errors.Is(err, rpc.ErrReadGateTimeout) {
		t.Fatalf("%v: want rpc.ErrReadGateTimeout", err)
	}

	// The caller's own cancellation is not a read-gate timeout.
	s = newSettler(77, func(ctx context.Context, _ uint32, _ uint64) error {
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.once(ctx, 4); errors.Is(err, rpc.ErrReadGateTimeout) || !errors.Is(err, context.Canceled) {
		t.Errorf("%v: want the caller's cancellation, not a read-gate timeout", err)
	}
}

// The discard timestamp a query sets never passes a hosted partition's
// published closed timestamp: a commit still in flight below the query's
// read timestamp lands above that, and must land above the discard too.
func TestTheDiscardNeverPassesAClosedTimestamp(t *testing.T) {
	closed := map[uint32]uint64{1: 120, 2: 80, 3: 300}
	byPID := func(pid uint32) (uint64, error) {
		if l, ok := closed[pid]; ok {
			return l, nil
		}
		return 0, errors.New("not hosted")
	}
	cases := []struct {
		name       string
		oldestRead uint64
		pids       []uint32
		want       uint64
	}{
		{"capped by the slowest partition", 200, []uint32{1, 2, 3}, 80},
		{"the oldest read when it is lower", 50, []uint32{1, 2, 3}, 50},
		{"no read in flight", 0, []uint32{1, 2, 3}, 0},
		{"a partition whose closed timestamp is unknown", 200, []uint32{1, 4}, 0},
	}
	for _, c := range cases {
		if got := discardTarget(c.oldestRead, c.pids, byPID, 0); got != c.want {
			t.Errorf("%s: discard target %d, want %d", c.name, got, c.want)
		}
	}
}

// The discard stays a grace window below the oldest read this node knows
// of. A transaction on ANOTHER node reads this node's partitions at its own
// start timestamp, which only that node pins: without the window, the next
// query here moved the discard past a remote transaction's start and its
// second read of the same partition failed as snapshot-too-old — the M5-1
// driver gate's two-reads test, one second into the transaction.
func TestTheDiscardLeavesRemoteReadersAGraceWindow(t *testing.T) {
	grace := uint64(1000) << hlc.LogicalBits
	now := hlc.Encode(1_800_000_000_000, 0)
	closed := func(uint32) (uint64, error) { return now, nil }
	if got := discardTarget(now, []uint32{1}, closed, grace); got != now-grace {
		t.Errorf("discard target %d, want %d (a grace below the oldest read %d)", got, now-grace, now)
	}
	// Capped by a closed timestamp, the window is below the cap.
	low := func(uint32) (uint64, error) { return now - 10, nil }
	if got := discardTarget(now, []uint32{1}, low, grace); got != now-10-grace {
		t.Errorf("capped discard target %d, want %d", got, now-10-grace)
	}
	// A target inside the window from zero leaves the discard where it is.
	if got := discardTarget(grace/2, []uint32{1}, closed, grace); got != 0 {
		t.Errorf("discard target %d inside the window, want 0 (leave it)", got)
	}
}

// A settle cut off by its caller's own context is not the partition's
// outcome: it is not remembered, and the next read settles again.
func TestACancelledSettleIsNotCached(t *testing.T) {
	var calls atomic.Int32
	s := newSettler(77, func(ctx context.Context, pid uint32, ts uint64) error {
		calls.Add(1)
		return ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.once(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("settle on a cancelled context = %v, want context.Canceled", err)
	}
	if err := s.once(context.Background(), 1); err != nil {
		t.Fatalf("the next settle = %v, want it to settle again and succeed", err)
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("settle ran %d times, want 2", n)
	}
}

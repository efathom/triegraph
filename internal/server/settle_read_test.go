package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// countingSettle records how often each partition was settled, and at
// which timestamp, holding each call long enough that concurrent callers
// for the same partition overlap it.
type countingSettle struct {
	mu    sync.Mutex
	calls map[uint32]int
	ts    map[uint32]uint64
	fail  map[uint32]error
}

func (c *countingSettle) settle(_ context.Context, pid uint32, ts uint64) error {
	c.mu.Lock()
	c.calls[pid]++
	c.ts[pid] = ts
	err := c.fail[pid]
	c.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	return err
}

func TestEachPartitionIsSettledOncePerQuery(t *testing.T) {
	boom := errors.New("partition 3 has no quorum")
	c := &countingSettle{calls: map[uint32]int{}, ts: map[uint32]uint64{},
		fail: map[uint32]error{3: boom}}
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

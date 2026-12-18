package cluster

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// Time on a partition advances only by applying a timestamped command, so
// a partition nobody writes to would hold its newest timestamp still and
// anything waiting on it (the delta stream, snapshot reads) would wait
// forever. An idle leader therefore proposes a CloseCommand.

// countCloses counts applied events that carry no ops: only a close
// notifies with none.
func countCloses(n *Node) *atomic.Int64 {
	var c atomic.Int64
	n.OnApply(func(e ApplyEvent) {
		if len(e.Ops) == 0 && e.Topology == nil {
			c.Add(1)
		}
	})
	return &c
}

func TestAnIdlePartitionsNewestTimestampAdvances(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = 50 * time.Millisecond
	})
	l0 := newestTS(t, n, 1)
	waitFor(t, "newest ts to advance", func() bool { return newestTS(t, n, 1) > l0 })
}

// The interval dwarfs the write gap. A stall on a loaded runner as long as
// the interval does make the partition idle, and a close then is right; a
// close any sooner is not.
func TestABusyPartitionIsNotClosed(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = 300 * time.Millisecond
	})
	// Every close, with how long the partition had applied nothing before
	// it. One after a whole interval of nothing is right: the writer
	// stalled (a slow disk, a starved runner). One sooner is a close of a
	// busy partition.
	var mu sync.Mutex
	var early []time.Duration
	last := time.Now()
	n.OnApply(func(e ApplyEvent) {
		mu.Lock()
		defer mu.Unlock()
		now := time.Now()
		if len(e.Ops) == 0 && e.Topology == nil && now.Sub(last) < 270*time.Millisecond {
			early = append(early, now.Sub(last))
		}
		last = now
	})
	deadline := time.Now().Add(1500 * time.Millisecond)
	for i := uint64(1); time.Now().Before(deadline); i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := n.Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set(kv.VertexStubKey(1, i), []byte("v"))
		})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(early) > 0 {
		t.Errorf("closes applied %v after the write before them, on a partition taking writes "+
			"every 10ms; a close waits for the 300ms interval less a tenth", early)
	}
}

func TestCloseIsOffOnAnUnmanagedStore(t *testing.T) {
	n := newNode(t, func(c *Config) { c.CloseInterval = 50 * time.Millisecond })
	closes := countCloses(n)
	time.Sleep(300 * time.Millisecond)
	if got := closes.Load(); got != 0 {
		t.Errorf("%d closes applied on an unmanaged store, want 0", got)
	}
}

func TestNegativeIntervalDisablesClose(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = -1
	})
	closes := countCloses(n)
	time.Sleep(300 * time.Millisecond)
	if got := closes.Load(); got != 0 {
		t.Errorf("%d closes applied with close disabled, want 0", got)
	}
}

func TestAStaleCloseIsRejectedAndRecordsNothing(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	idx, _ := n.AppliedIndex(1)
	if err := n.applyClose(1, 2, &rpc.CloseCommand{StoreTs: 100}); err == nil {
		t.Fatal("a close at ts 100 over L=100 was accepted")
	}
	if got := newestTS(t, n, 1); got != 100 {
		t.Errorf("L = %d after a stale close, want 100", got)
	}
	if got, _ := n.AppliedIndex(1); got != idx {
		t.Errorf("applied index %d after a stale close, want %d", got, idx)
	}
}

func TestACloseOnASealedPartitionIsRejectedButRecorded(t *testing.T) {
	n := openManagedNode(t)
	if err := n.applySeal(1, 1, &rpc.SealCommand{StoreTs: 100}); err != nil {
		t.Fatal(err)
	}
	if err := n.applyClose(1, 2, &rpc.CloseCommand{StoreTs: 200}); !errors.Is(err, ErrSealed) {
		t.Fatalf("close on a sealed partition = %v, want ErrSealed", err)
	}
	if got := newestTS(t, n, 1); got != 200 {
		t.Errorf("L = %d, want 200: a seal-rejected close records its applied state", got)
	}
	if got, _ := n.AppliedIndex(1); got != 2 {
		t.Errorf("applied index = %d, want 2", got)
	}
}

// twoPartitions is a managed node hosting partitions 1 and 2, both led
// here, with no PD.
func twoPartitions(t *testing.T, interval time.Duration) *Node {
	t.Helper()
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = interval
		c.Partitions[2] = Partition{Voters: []uint64{1}}
	})
	if err := n.Campaign(2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 2 to lead", func() bool { return n.LeaderID(2) == 1 })
	return n
}

// With two partitions and no PD there is no timestamp that orders across
// them: the closer waits for the link instead of failing for every led
// partition on every tick.
func TestTheCloserWaitsForPDOnAMultiPartitionNode(t *testing.T) {
	var buf syncBuffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	_ = twoPartitions(t, 20*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	if got := buf.String(); strings.Contains(got, "needs PD") {
		t.Errorf("the closer kept proposing without PD:\n%s", got)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Idle partitions are closed at one timestamp per tick, not one each.
func TestIdleClosesShareOneTimestampPerTick(t *testing.T) {
	n := twoPartitions(t, 50*time.Millisecond)
	var allocs, next atomic.Uint64
	next.Store(1_000_000)
	f := func(context.Context) (uint64, error) {
		allocs.Add(1)
		return next.Add(1), nil
	}
	closes := countCloses(n)
	n.tsFn.Store(&f)
	waitFor(t, "closes on both partitions", func() bool { return closes.Load() >= 8 })
	a, c := allocs.Load(), uint64(closes.Load())
	if a*3 > c*2 { // one timestamp serves two partitions' closes: ~c/2
		t.Errorf("%d timestamps allocated for %d closes, want about one per tick (half as many)", a, c)
	}
}

// Close does not return while the closer's goroutines can still read the
// store it is about to close.
func TestCloseJoinsTheCloserBeforeTheStore(t *testing.T) {
	n := twoPartitions(t, 10*time.Millisecond)
	f := func(context.Context) (uint64, error) { return uint64(time.Now().UnixNano()), nil }
	n.tsFn.Store(&f)
	time.Sleep(100 * time.Millisecond)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { n.loops.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close returned with the closer or sweeper still running")
	}
}

// A tick handled late is followed at once by the next, which the ticker
// kept: the two look at the applied index a moment apart, not an interval
// apart. A partition taking writes is not idle for having applied nothing
// in that moment.
func TestTwoTicksAMomentApartAreNotAnIdleInterval(t *testing.T) {
	const every = 300 * time.Millisecond
	tr := newIdleTracker(every)
	t0 := time.Unix(1000, 0)
	if tr.still(1, 7, t0) {
		t.Fatal("idle on the first look")
	}
	if tr.still(1, 7, t0.Add(10*time.Millisecond)) {
		t.Error("idle after 10ms of an interval of 300ms")
	}
	if tr.still(1, 7, t0.Add(every*8/10)) {
		t.Error("idle after 8/10 of an interval")
	}
	if !tr.still(1, 7, t0.Add(every)) {
		t.Error("not idle after a whole interval at one index")
	}
	if tr.still(1, 8, t0.Add(every+time.Millisecond)) {
		t.Error("idle at a new index")
	}
	tr.set(1, 9, t0.Add(2*every))
	if tr.still(1, 9, t0.Add(2*every+time.Millisecond)) {
		t.Error("idle a moment after its own close")
	}
	if !tr.still(1, 9, t0.Add(3*every)) {
		t.Error("not idle an interval after its own close")
	}
}

// An idle partition is closed every interval, however long a close takes
// within one: here a fifth of it.
//
// The interval is long enough for the close to stay within it on a loaded
// -race runner. At 50ms, a proposal there took the close past the interval
// -- the next tick then finds it still in flight and is rightly skipped --
// and the test saw every other interval closed, which is also what the bug
// it guards against looks like (CI, PR #66: 20 closes in 40 intervals).
func TestAnIdlePartitionIsClosedEveryIntervalWhenClosesAreSlow(t *testing.T) {
	const (
		every     = 250 * time.Millisecond
		intervals = 16
	)
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = every
	})
	n.closeDelay.Store(int64(every / 5))
	time.Sleep(3 * every) // past the first close
	closes := countCloses(n)
	time.Sleep(intervals * every)
	// About 16 when closes keep the interval; the bug this guards against
	// gives about 8 (every other interval). Over 11 leaves a loaded runner
	// room to lose a quarter of its ticks without failing.
	if got := closes.Load(); got <= intervals*3/4-1 {
		t.Errorf("%d closes in %d intervals, want about %d", got, intervals, intervals)
	}
}

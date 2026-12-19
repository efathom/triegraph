package cluster

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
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
//
// Each close is judged at its decision, against the writes before it: when
// the closer read the applied index it judged idle, the last write applied
// must have been issued at least the interval less a tenth before. Judged
// by when it landed, a close rightly decided in a writer stall lands just
// after the first write the writer gets out once it resumes, and looks
// like a close of a busy partition (CI, PR #66 and #65).
//
// A write's issue time is no later than its apply, and the closer cannot
// see an index before it is applied, so a correct closer never fails this.
// Only a write whose apply was heard before the decision counts: one heard
// after was either applied after the read, or applied before it with the
// index then standing from after its issue.
func TestABusyPartitionIsNotClosed(t *testing.T) {
	const every = 300 * time.Millisecond
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = every
	})
	type heard struct{ at, issued time.Time }
	var (
		mu        sync.Mutex
		issued    = map[string]time.Time{} // a write's key: when it was issued
		writes    []heard                  // applies of writes, in order
		decisions []time.Time
	)
	n.OnApply(func(e ApplyEvent) {
		if len(e.Ops) == 0 {
			return
		}
		now := time.Now()
		mu.Lock()
		defer mu.Unlock()
		if at, ok := issued[string(e.Ops[0].Key)]; ok {
			writes = append(writes, heard{now, at})
		}
	})
	decided := func(_ uint32, read time.Time) {
		mu.Lock()
		defer mu.Unlock()
		decisions = append(decisions, read)
	}
	n.closeDecided.Store(&decided)
	deadline := time.Now().Add(1500 * time.Millisecond)
	for i := uint64(1); time.Now().Before(deadline); i++ {
		key := kv.VertexStubKey(1, i)
		mu.Lock()
		issued[string(key)] = time.Now()
		mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := n.Write(ctx, 1, func(x *kv.Txn) error { return x.Set(key, []byte("v")) })
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(writes) == 0 {
		t.Fatal("no write was heard applied: the writes' keys are not what the listener sees")
	}
	var early []time.Duration
	for _, d := range decisions {
		var last time.Time
		for _, w := range writes {
			if w.at.Before(d) {
				last = w.issued
			}
		}
		if !last.IsZero() && d.Sub(last) < every-every/10 {
			early = append(early, d.Sub(last))
		}
	}
	if len(early) > 0 {
		t.Errorf("closes decided %v after the last write issued before them, on a partition taking "+
			"writes every 10ms; a close waits for the 300ms interval less a tenth", early)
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
//
// Judged by the closes themselves: a timestamp that both partitions' closes
// landed at was allocated once for both. Counting allocations against
// closes instead depends on every tick finding both partitions idle, and a
// close that outlasts the interval on a loaded runner leaves its partition
// in flight for the next tick, which then closes the other alone (CI: "5
// timestamps allocated for 8 closes").
func TestIdleClosesShareOneTimestampPerTick(t *testing.T) {
	n := twoPartitions(t, 50*time.Millisecond)
	var next atomic.Uint64
	next.Store(1_000_000)
	f := func(context.Context) (uint64, error) { return next.Add(1), nil }
	var (
		mu   sync.Mutex
		byTS = map[uint64]map[uint32]bool{} // a close's timestamp: the partitions closed at it
	)
	shared := func() int {
		mu.Lock()
		defer mu.Unlock()
		k := 0
		for _, pids := range byTS {
			if len(pids) == 2 {
				k++
			}
		}
		return k
	}
	n.OnApply(func(e ApplyEvent) {
		if len(e.Ops) != 0 || e.Topology != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if byTS[e.TS] == nil {
			byTS[e.TS] = map[uint32]bool{}
		}
		byTS[e.TS][e.PID] = true
	})
	n.tsFn.Store(&f)
	// One timestamp per partition gives none shared, however long it runs.
	if !testkit.Within(10*time.Second, func() bool { return shared() >= 4 }) {
		k := shared()
		mu.Lock()
		defer mu.Unlock()
		t.Errorf("%d timestamps shared by both partitions' closes, want 4; closes by timestamp: %v", k, byTS)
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
// Judged by the gaps between the closer's decisions (closeDecided), not by
// counting closes in a window of sleeps: a correct closer decides about
// every interval, and the bug this guards against (dating a close's idle
// time from when it finished) decides every other interval. The median
// gap tells the two apart however many single gaps a stalled runner
// stretches (CI, PR #66: 11 closes in 16 intervals).
//
// The interval is scaled for the runner: the close must stay within it.
// When it does not, the next tick finds it still in flight and is rightly
// skipped, which is also what the bug looks like (CI, PR #66: at 50ms, 20
// closes in 40 intervals).
func TestAnIdlePartitionIsClosedEveryIntervalWhenClosesAreSlow(t *testing.T) {
	every := testkit.Scale(250 * time.Millisecond)
	const gaps = 12
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = every
	})
	n.closeDelay.Store(int64(every / 5))
	var (
		mu        sync.Mutex
		decisions []time.Time
	)
	decided := func(_ uint32, read time.Time) {
		mu.Lock()
		defer mu.Unlock()
		decisions = append(decisions, read)
	}
	n.closeDecided.Store(&decided)
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(decisions)
	}
	// The first decision follows the first look, not a close: skipped.
	testkit.WaitFor(t, 30*time.Second, func() bool { return count() >= gaps+2 }, "%d close decisions", gaps+2)
	mu.Lock()
	ds := slices.Clone(decisions[1 : gaps+2])
	mu.Unlock()
	var between []time.Duration
	for i := 1; i < len(ds); i++ {
		between = append(between, ds[i].Sub(ds[i-1]))
	}
	sorted := slices.Clone(between)
	slices.Sort(sorted)
	// About one interval when closes keep it; about two for the bug.
	if median := sorted[len(sorted)/2]; median > every*3/2 {
		t.Errorf("closes decided a median %v apart at an interval of %v, want about one interval; gaps %v",
			median, every, between)
	}
}

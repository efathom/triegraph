package pd

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeClock lets a test move time forward, backward, or not at all —
// including the backwards jump that is the entire reason the watermark
// exists.
type fakeClock struct {
	mu sync.Mutex
	ms int64
}

func (c *fakeClock) NowMilli() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ms
}

func (c *fakeClock) set(ms int64) {
	c.mu.Lock()
	c.ms = ms
	c.mu.Unlock()
}

// recorder captures every watermark the TSO persisted.
type recorder struct {
	mu   sync.Mutex
	saw  []int64
	fail error
}

func (r *recorder) persist(w int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return r.fail
	}
	r.saw = append(r.saw, w)
	return nil
}

func (r *recorder) last() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.saw) == 0 {
		return 0
	}
	return r.saw[len(r.saw)-1]
}

func newTestTSO(t *testing.T, startMs int64) (*TSO, *fakeClock, *recorder) {
	t.Helper()
	c := &fakeClock{ms: startMs}
	r := &recorder{}
	return NewTSO(c, 3*time.Second, r.persist), c, r
}

func TestEncodeRoundTrips(t *testing.T) {
	for _, c := range []struct {
		p int64
		l uint32
	}{{0, 0}, {1, 1}, {1758000000000, 0}, {1758000000000, MaxLogical}} {
		ts := Encode(c.p, c.l)
		if Physical(ts) != c.p || Logical(ts) != c.l {
			t.Errorf("Encode(%d,%d) round-tripped to (%d,%d)",
				c.p, c.l, Physical(ts), Logical(ts))
		}
	}
}

func TestNextIsStrictlyIncreasing(t *testing.T) {
	tso, clock, _ := newTestTSO(t, 1_000_000)
	var prev uint64
	for i := 0; i < 10_000; i++ {
		if i%1000 == 0 {
			clock.set(clock.NowMilli() + 1)
		}
		ts, err := tso.Next()
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("timestamp %d did not exceed %d at iteration %d", ts, prev, i)
		}
		prev = ts
	}
}

// THE invariant. Everything else in this package is recoverable; this is not.
func TestNoTimestampReachesTheWatermark(t *testing.T) {
	tso, clock, rec := newTestTSO(t, 1_000_000)
	for i := 0; i < 5_000; i++ {
		clock.set(clock.NowMilli() + 1)
		ts, err := tso.Next()
		if err != nil {
			t.Fatal(err)
		}
		if w := rec.last(); w != 0 && Physical(ts) >= w {
			t.Fatalf("issued physical %d at or beyond the persisted watermark %d",
				Physical(ts), w)
		}
	}
}

// Failover with a clock that went BACKWARDS.
func TestFailoverSurvivesABackwardClock(t *testing.T) {
	oldTSO, oldClock, rec := newTestTSO(t, 5_000_000)
	var highest uint64
	for i := 0; i < 2_000; i++ {
		oldClock.set(oldClock.NowMilli() + 1)
		ts, err := oldTSO.Next()
		if err != nil {
			t.Fatal(err)
		}
		highest = ts
	}
	persisted := rec.last()
	if persisted == 0 {
		t.Fatal("the TSO never persisted a watermark, so failover has nothing to recover from")
	}

	newClock := &fakeClock{ms: 5_000_000 - 3_600_000}
	newTSO := NewTSO(newClock, 3*time.Second, (&recorder{}).persist)
	newTSO.Recover(persisted)

	ts, err := newTSO.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ts <= highest {
		t.Fatalf("after failover the first timestamp %d did not exceed the old leader's last %d "+
			"(physical %d vs %d) — the clock was rewound",
			ts, highest, Physical(ts), Physical(highest))
	}
}

// Logical exhaustion inside one millisecond must advance physical, never wrap.
func TestLogicalExhaustionAdvancesPhysical(t *testing.T) {
	tso, clock, _ := newTestTSO(t, 2_000_000)
	clock.set(2_000_000)

	first, err := tso.Next()
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for i := 0; i < MaxLogical+10; i++ {
		ts, err := tso.Next()
		if err != nil {
			t.Fatal(err)
		}
		if ts <= last && last != 0 {
			t.Fatalf("timestamp went backwards at %d: %d after %d", i, ts, last)
		}
		last = ts
	}
	if Physical(last) <= Physical(first) {
		t.Errorf("physical stayed at %d through logical exhaustion; it must advance",
			Physical(last))
	}
}

func TestLeaseReservesTheWindow(t *testing.T) {
	tso, _, _ := newTestTSO(t, 3_000_000)
	const n = 10_000
	first, err := tso.Lease(n)
	if err != nil {
		t.Fatal(err)
	}
	next, err := tso.Next()
	if err != nil {
		t.Fatal(err)
	}
	if next <= first {
		t.Fatalf("Next() = %d, inside or before the leased window starting at %d", next, first)
	}
	lastOfLease := Encode(Physical(first), Logical(first)+n-1)
	if next <= lastOfLease {
		t.Fatalf("Next() = %d collides with the leased window ending at %d", next, lastOfLease)
	}
}

func TestLeaseRejectsAnImpossibleWindow(t *testing.T) {
	tso, _, _ := newTestTSO(t, 1_000)
	if _, err := tso.Lease(0); err == nil {
		t.Error("a zero-length lease was accepted")
	}
	if _, err := tso.Lease(MaxLogical + 2); !errors.Is(err, ErrLeaseTooLarge) {
		t.Error("a lease larger than one millisecond's logical space was accepted")
	}
}

// If the watermark cannot be persisted, NO timestamp may be issued.
func TestPersistFailureBlocksIssuance(t *testing.T) {
	clock := &fakeClock{ms: 4_000_000}
	rec := &recorder{fail: errors.New("raft is down")}
	tso := NewTSO(clock, 3*time.Second, rec.persist)

	if _, err := tso.Next(); err == nil {
		t.Fatal("a timestamp was issued while the watermark could not be persisted")
	}
}

func TestNextIsSafeUnderConcurrency(t *testing.T) {
	tso, _, _ := newTestTSO(t, 6_000_000)
	const workers, each = 8, 500

	var mu sync.Mutex
	seen := make(map[uint64]bool, workers*each)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				ts, err := tso.Next()
				if err != nil {
					t.Errorf("Next: %v", err)
					return
				}
				mu.Lock()
				if seen[ts] {
					t.Errorf("timestamp %d was issued twice", ts)
				}
				seen[ts] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != workers*each {
		t.Errorf("got %d distinct timestamps, want %d", len(seen), workers*each)
	}
}

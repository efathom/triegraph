package pd

import (
	"context"
	"net"
	"testing"
	"time"
)

func freeAddr(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := l.Addr().String()
	_ = l.Close()
	return a
}

// singlePD is a one-voter PD, enough to exercise everything but failover.
func singlePD(t *testing.T) *Node { return singlePDWith(t, nil) }

// singlePDWith is singlePD with a tweak to the config before Open.
func singlePDWith(t *testing.T, tweak func(*Config)) *Node {
	t.Helper()
	addr := freeAddr(t)
	cfg := Config{
		NodeID:  1,
		Addr:    addr,
		Peers:   map[uint64]string{1: addr},
		RaftDir: t.TempDir(),
		TickMS:  20,
	}
	if tweak != nil {
		tweak(&cfg)
	}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	waitFor(t, "PD leader", n.IsLeader)
	return n
}

func waitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The end-to-end oracle: timestamps come out increasing, and the watermark
// they were served under is durably in the state machine.
func TestNodeServesMonotonicTimestamps(t *testing.T) {
	n := singlePD(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var prev uint64
	for i := 0; i < 2_000; i++ {
		ts, err := n.Tso(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("timestamp %d did not exceed %d", ts, prev)
		}
		prev = ts
	}
	if w := n.State().Watermark(); w == 0 {
		t.Fatal("no watermark was replicated; failover would have nothing to recover from")
	}
	if Physical(prev) >= n.State().Watermark() {
		t.Fatalf("issued physical %d at or beyond the replicated watermark %d",
			Physical(prev), n.State().Watermark())
	}
}

// A follower must refuse rather than serve from its own clock.
func TestTsoRequiresLeadership(t *testing.T) {
	n := singlePD(t)
	n.stepDownForTest()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := n.Tso(ctx, 1); err == nil {
		t.Error("a non-leader served a timestamp")
	}
}

// Commands replicate and land in the state machine.
func TestProposeReachesTheStateMachine(t *testing.T) {
	n := singlePD(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b, err := EncodePutStore(&Store{ID: 4, Addr: "d"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Propose(ctx, b); err != nil {
		t.Fatal(err)
	}
	if got := n.State().Directory().Stores[4]; got == nil || got.Addr != "d" {
		t.Errorf("store 4 = %+v", got)
	}
}

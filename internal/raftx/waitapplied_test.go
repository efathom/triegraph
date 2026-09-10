package raftx

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A waiter that arrives after its index is already applied must return
// immediately. Registering first and checking afterwards loses the
// wakeup: the apply loop has already passed, and nothing broadcasts again
// until the next entry -- which, on an idle group, is never.
func TestWaitAppliedReturnsImmediatelyWhenAlreadyApplied(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	if err := g.Propose([]byte("a")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the proposal to apply", func() bool { return log.count() >= 1 })

	idx := g.AppliedIndex()
	if idx == 0 {
		t.Fatal("nothing applied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.WaitApplied(ctx, idx); err != nil {
		t.Fatalf("waiting for an index already applied: %v", err)
	}
}

// The point of the call: block until the state machine catches up.
func TestWaitAppliedBlocksUntilTheIndexIsApplied(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	target := g.AppliedIndex() + 1

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		done <- g.WaitApplied(ctx, target)
	}()

	select {
	case err := <-done:
		t.Fatalf("returned before anything further was applied: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := g.Propose([]byte("a")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("still blocked after the index was applied")
	}
	if got := g.AppliedIndex(); got < target {
		t.Fatalf("returned at applied=%d, below the requested %d", got, target)
	}
}

// A cancelled waiter must return promptly AND deregister. A leaked
// registration is a slow leak on a read-heavy follower, which is exactly
// where this call is meant to be used.
func TestWaitAppliedHonoursCancellationWithoutLeaking(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	target := g.AppliedIndex() + 1000

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.WaitApplied(ctx, target) }()
	waitFor(t, "the waiter to register", func() bool {
		g.waitMu.Lock()
		defer g.waitMu.Unlock()
		return len(g.waiters) == 1
	})
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not return")
	}

	g.waitMu.Lock()
	n := len(g.waiters)
	g.waitMu.Unlock()
	if n != 0 {
		t.Errorf("%d waiter registrations left behind after cancellation", n)
	}
}

// A stopped group must release its waiters rather than holding them until
// their contexts expire.
func TestWaitAppliedReturnsWhenTheGroupStops(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	target := g.AppliedIndex() + 1000

	done := make(chan error, 1)
	go func() {
		done <- g.WaitApplied(context.Background(), target)
	}()
	waitFor(t, "the waiter to register", func() bool {
		g.waitMu.Lock()
		defer g.waitMu.Unlock()
		return len(g.waiters) == 1
	})
	g.Stop()

	select {
	case err := <-done:
		if err == nil {
			t.Error("a waiter on a stopped group returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stopping the group did not release the waiter")
	}
}

// WaitApplied without a context is a programming error, not a wait
// forever.
func TestWaitAppliedRejectsANilContext(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	//nolint:staticcheck // deliberately passing nil to assert the guard
	if err := g.WaitApplied(nil, 1); err == nil {
		t.Error("a nil context was accepted")
	}
}

package sampling

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQuotaAdmitsUpToTheBudgetThenQueues(t *testing.T) {
	q := NewQuota(100)
	rel1, err := q.Acquire(context.Background(), 60)
	if err != nil {
		t.Fatal(err)
	}
	// 40 left: a 50 must wait.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := q.Acquire(ctx, 50); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a request over the remaining budget returned %v, want to wait out the context", err)
	}
	rel1()
	rel2, err := q.Acquire(context.Background(), 50)
	if err != nil {
		t.Fatalf("after a release the same request failed: %v", err)
	}
	rel2()
}

func TestQuotaRefusesWhatCanNeverFit(t *testing.T) {
	q := NewQuota(100)
	if _, err := q.Acquire(context.Background(), 101); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("got %v, want ErrQuotaExceeded", err)
	}
}

func TestQuotaWakesAWaiterOnRelease(t *testing.T) {
	q := NewQuota(10)
	rel, _ := q.Acquire(context.Background(), 10)
	done := make(chan error, 1)
	go func() {
		r, err := q.Acquire(context.Background(), 5)
		if err == nil {
			r()
		}
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for q.Queued() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q.Queued() != 1 {
		t.Fatalf("queued = %d, want 1", q.Queued())
	}
	rel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("the waiter was not woken by the release")
	}
}

func TestQuotaReleaseIsIdempotent(t *testing.T) {
	q := NewQuota(10)
	rel, _ := q.Acquire(context.Background(), 10)
	rel()
	rel()
	if _, err := q.Acquire(context.Background(), 10); err != nil {
		t.Fatalf("a double release should not have over-credited or broken the quota: %v", err)
	}
}

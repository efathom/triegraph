package testkit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestScaleMultipliesBySlow(t *testing.T) {
	if got, want := Scale(time.Second), time.Duration(float64(time.Second)*Slow()); got != want {
		t.Fatalf("Scale(1s) = %v, want %v", got, want)
	}
	if Slow() < 1 {
		t.Fatalf("Slow() = %v, want at least 1", Slow())
	}
}

func TestWithinSeesAConditionThatComesTrue(t *testing.T) {
	var n atomic.Int32
	if !Within(time.Second, func() bool { return n.Add(1) >= 5 }) {
		t.Fatal("Within gave up on a condition that held on the fifth poll")
	}
}

func TestWithinGivesUp(t *testing.T) {
	start := time.Now()
	if Within(20*time.Millisecond, func() bool { return false }) {
		t.Fatal("Within reported a condition that never held")
	}
	if took := time.Since(start); took < Scale(20*time.Millisecond) {
		t.Fatalf("Within gave up after %v, before its deadline", took)
	}
}

func TestConvergeReturnsTheAgreedValue(t *testing.T) {
	var polls atomic.Int32
	got := Converge(t, time.Second, []uint64{1, 2, 3}, func(id uint64) (int, error) {
		if id == 3 && polls.Add(1) < 3 {
			return 0, errors.New("not yet")
		}
		return 7, nil
	}, "the value")
	if got != 7 {
		t.Fatalf("Converge = %d, want 7", got)
	}
}

func TestRetryStopsOnARejectedError(t *testing.T) {
	stop := errors.New("stop")
	calls := 0
	err := Retry(context.Background(), func(err error) bool { return !errors.Is(err, stop) }, func() error {
		calls++
		if calls < 3 {
			return errors.New("again")
		}
		return stop
	})
	if !errors.Is(err, stop) || calls != 3 {
		t.Fatalf("Retry = %v after %d calls, want stop after 3", err, calls)
	}
}

func TestRetryEndsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	again := errors.New("again")
	err := Retry(ctx, nil, func() error { return again })
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, again) {
		t.Fatalf("Retry = %v, want the deadline wrapping the last error", err)
	}
}

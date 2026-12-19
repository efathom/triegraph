// Package testkit holds the timing helpers shared by triegraph's tests:
// bounded waits, cross-node convergence, retries across a leader change, and
// one slowness factor that scales every test deadline.
//
// It is for tests only. Production code must never import it.
//
// The rule the helpers encode: a test waits for a condition rather than
// reading once or sleeping, and a deadline is only ever an upper bound on
// how long a correct system may take, scaled by [Slow] for the machine the
// tests run on. A lower bound a test proves ("the log was held for at least
// CopyPinFor") is never scaled.
package testkit

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

// SlowEnv names the environment variable that sets [Slow].
const SlowEnv = "TRIEGRAPH_TEST_SLOW"

var slow = sync.OnceValue(func() float64 {
	v := os.Getenv(SlowEnv)
	if v == "" {
		if raceEnabled {
			return 2
		}
		return 1
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 1 {
		panic(fmt.Sprintf("testkit: %s=%q: want a number of at least 1", SlowEnv, v))
	}
	return f
})

// Slow is the factor test deadlines, and test-only intervals whose ratio to
// the work matters, are multiplied by. It is TRIEGRAPH_TEST_SLOW when set (a
// number of at least 1); otherwise 1, or 2 in a binary built with -race.
// CI sets it to 3: a shared 2-4 core runner under -race is far slower than a
// laptop.
func Slow() float64 { return slow() }

// Scale is d times [Slow]. Use it for deadlines, and for intervals whose
// ratio to the work under test matters (a close interval, a stall timeout).
// Do not use it to weaken a lower bound a test proves.
func Scale(d time.Duration) time.Duration {
	return time.Duration(float64(d) * Slow())
}

// Within polls cond until it holds and reports true, or reports false once
// Scale(timeout) has passed without it holding. It polls every millisecond
// at first, backing off to every 50ms, so a cheap condition is seen at once
// and an expensive one is not hammered.
func Within(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(Scale(timeout))
	pause := time.Millisecond
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

// WaitFor is [Within] that fails the test with the formatted message when
// cond does not hold in time.
func WaitFor(t testing.TB, timeout time.Duration, cond func() bool, msgf string, args ...any) {
	t.Helper()
	if !Within(timeout, cond) {
		t.Fatalf("timed out after %v waiting for %s", Scale(timeout), fmt.Sprintf(msgf, args...))
	}
}

// Converge waits until read returns one equal, error-free value for every
// id in a single pass, and returns that value. It is for comparisons across
// nodes (counts, digests, applied indexes): reading each node once, at
// whatever moment, compares states the system was never in together. On
// timeout it fails the test with the message and the last pass's values.
func Converge[T comparable](t testing.TB, timeout time.Duration, ids []uint64,
	read func(id uint64) (T, error), msgf string, args ...any) T {
	t.Helper()
	var (
		got  T
		last string
	)
	ok := Within(timeout, func() bool {
		var first T
		last = ""
		same := true
		for i, id := range ids {
			v, err := read(id)
			if err != nil {
				last += fmt.Sprintf(" %d:%v", id, err)
				same = false
				continue
			}
			last += fmt.Sprintf(" %d:%v", id, v)
			if i == 0 {
				first = v
			} else if v != first {
				same = false
			}
		}
		got = first
		return same
	})
	if !ok {
		t.Fatalf("timed out after %v waiting for %s to converge; last read:%s",
			Scale(timeout), fmt.Sprintf(msgf, args...), last)
	}
	return got
}

// Retry calls fn until it returns nil, returns an error retryable rejects,
// or ctx ends, pausing 50ms between attempts. It returns nil, the rejected
// error, or ctx's error wrapping the last attempt's. It is for operations
// that may meet a leader change (not leader, a dropped proposal, an
// attempt's own deadline). A nil retryable retries every error.
func Retry(ctx context.Context, retryable func(error) bool, fn func() error) error {
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if retryable != nil && !retryable(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last: %w)", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

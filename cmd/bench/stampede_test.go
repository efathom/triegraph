package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStampedeVerdict(t *testing.T) {
	ok := w1Stats{readP99: 4 * time.Millisecond, hopP99: 40 * time.Millisecond}
	if pass, why := stampedeVerdict(ok, samplerStats{served: 10}); !pass {
		t.Fatalf("clean run failed: %v", why)
	}
	if pass, _ := stampedeVerdict(w1Stats{readP99: 6 * time.Millisecond, hopP99: 1}, samplerStats{served: 1}); pass {
		t.Error("point-read p99 over 5 ms passed")
	}
	if pass, _ := stampedeVerdict(w1Stats{readP99: 1, hopP99: 60 * time.Millisecond}, samplerStats{served: 1}); pass {
		t.Error("2-hop p99 over 50 ms passed")
	}
	if pass, _ := stampedeVerdict(ok, samplerStats{served: 1, exhausted: 1000}); !pass {
		t.Error("RESOURCE_EXHAUSTED refusals are allowed and failed the verdict")
	}
	if pass, why := stampedeVerdict(ok, samplerStats{served: 1, failed: 1, firstFailure: "boom"}); pass || len(why) == 0 {
		t.Error("a non-quota sampler failure passed")
	}
	if pass, _ := stampedeVerdict(ok, samplerStats{}); pass {
		t.Error("a run that served nothing passed")
	}

	// A request queued past its deadline is the quota's other answer: it
	// lands in exhausted, and the verdict tolerates it.
	var s samplerStats
	for _, err := range []error{
		nil,
		status.Error(codes.ResourceExhausted, "draw quota"),
		status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
		context.DeadlineExceeded,
	} {
		switch classify(err) {
		case outcomeServed:
			s.served++
		case outcomeExhausted:
			s.exhausted++
		default:
			s.failed++
		}
	}
	if s.served != 1 || s.exhausted != 3 || s.failed != 0 {
		t.Fatalf("classified as served %d exhausted %d failed %d, want 1/3/0", s.served, s.exhausted, s.failed)
	}
	if pass, why := stampedeVerdict(ok, s); !pass {
		t.Errorf("a run whose only errors were deadline overruns failed: %v", why)
	}
	for _, err := range []error{
		status.Error(codes.Unavailable, "connection refused"),
		status.Error(codes.Internal, "boom"),
		errors.New("plain"),
	} {
		if classify(err) != outcomeFailed {
			t.Errorf("%v classified as %v, want failed", err, classify(err))
		}
	}
}

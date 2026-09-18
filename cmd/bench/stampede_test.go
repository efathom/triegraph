package main

import (
	"testing"
	"time"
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
}

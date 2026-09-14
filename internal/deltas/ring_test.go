package deltas

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

func TestRingReplaysSinceAndSignalsResync(t *testing.T) {
	r := NewRing(4)
	for ts := uint64(1); ts <= 6; ts++ {
		r.Append([]Entry{{TS: ts, Src: ts, Dst: ts + 1, EType: 3}})
	}
	// Capacity 4: entries 1 and 2 are gone. Asking since 1 is a resync.
	out, resync, next := r.Since(1, 10)
	if !resync {
		t.Fatal("since predates the ring but no resync")
	}
	if len(out) != 4 || out[0].TS != 3 || next != 6 {
		t.Fatalf("after resync got %d entries from %d, next %d", len(out), out[0].TS, next)
	}
	// Since 2 is exactly the eviction edge: nothing after 2 was lost.
	if _, resync, _ := r.Since(2, 10); resync {
		t.Error("since the newest evicted TS should not resync")
	}
	out, resync, next = r.Since(4, 10)
	if resync || len(out) != 2 || out[0].TS != 5 || next != 6 {
		t.Fatalf("since 4: %v %v %d", out, resync, next)
	}
	out, _, _ = r.Since(6, 10)
	if len(out) != 0 {
		t.Fatalf("since the head: %v", out)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.Wait(ctx, 6); err == nil {
		t.Fatal("Wait returned with nothing new")
	}
	go func() { time.Sleep(10 * time.Millisecond); r.Append([]Entry{{TS: 7}}) }()
	if err := r.Wait(context.Background(), 6); err != nil {
		t.Fatal(err)
	}
}

// A fresh ring replays everything from 0 without a resync, and a ring
// that grows keeps its order.
func TestRingGrowsToCapacityInOrder(t *testing.T) {
	r := NewRing(4096)
	var es []Entry
	for ts := uint64(1); ts <= 3000; ts++ {
		es = append(es, Entry{TS: ts})
	}
	r.Append(es[:1500])
	r.Append(es[1500:])
	out, resync, next := r.Since(0, 10000)
	if resync || len(out) != 3000 || next != 3000 {
		t.Fatalf("got %d entries, resync %v, next %d", len(out), resync, next)
	}
	for i, e := range out {
		if e.TS != uint64(i+1) {
			t.Fatalf("entry %d has TS %d", i, e.TS)
		}
	}
}

// One timestamp's entries are never split by max: the cursor is a TS.
func TestSinceDoesNotSplitABatch(t *testing.T) {
	r := NewRing(16)
	r.Append([]Entry{{TS: 1, Src: 1}, {TS: 2, Src: 2}, {TS: 2, Src: 3}, {TS: 2, Src: 4}, {TS: 3, Src: 5}})
	out, _, next := r.Since(0, 2)
	if len(out) != 4 || next != 2 {
		t.Fatalf("got %d entries to %d, want all four through TS 2", len(out), next)
	}
	out, _, next = r.Since(next, 2)
	if len(out) != 1 || next != 3 {
		t.Fatalf("continuation: %v %d", out, next)
	}
}

func TestHubDecodesAdjacencyOps(t *testing.T) {
	h := NewHub(16)
	h.OnApply(1, 42, []kv.Op{
		{Key: kv.AdjOutKey(1, 5, 3, 9, 0)},
		{Key: kv.AdjOutKey(1, 5, 3, 10, 0), Delete: true},
		{Key: kv.VertexStubKey(1, 5)},     // not an edge
		{Key: kv.AdjInKey(1, 9, 3, 5, 0)}, // the mirror row: not a second edge
	})
	out, _, _ := h.Ring(1).Since(0, 10)
	if len(out) != 2 {
		t.Fatalf("got %d entries, want 2: %+v", len(out), out)
	}
	if out[0] != (Entry{TS: 42, Src: 5, Dst: 9, EType: 3}) || !out[1].Del || out[1].Dst != 10 {
		t.Errorf("entries = %+v", out)
	}
	if ps := h.Partitions(); len(ps) != 1 || ps[0] != 1 {
		t.Errorf("partitions = %v", ps)
	}
	// Wait across rings wakes on an append to any of them.
	done := make(chan error, 1)
	go func() { done <- h.Wait(context.Background(), map[uint32]uint64{1: 42, 2: 0}) }()
	time.Sleep(10 * time.Millisecond)
	h.OnApply(2, 7, []kv.Op{{Key: kv.AdjOutKey(2, 1, 1, 2, 0)}})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Hub.Wait did not wake on an append to another ring")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := h.Wait(ctx, map[uint32]uint64{1: 42, 2: 7}); err == nil {
		t.Error("Hub.Wait returned with nothing new")
	}
}

// A ring born after history, or reset by a snapshot install, tells a
// subscriber from before that point to resync; one from at or after it
// is served normally.
func TestResetMarksEverythingBeforeItAsLost(t *testing.T) {
	r := NewRing(8)
	r.Append([]Entry{{TS: 5}, {TS: 6}})
	r.Reset(20)
	if out, resync, _ := r.Since(0, 10); !resync || len(out) != 0 {
		t.Fatalf("since 0 after a reset at 20: %v resync=%v; want resync and nothing held", out, resync)
	}
	if _, resync, _ := r.Since(19, 10); !resync {
		t.Error("since 19 < reset 20 should resync")
	}
	if _, resync, _ := r.Since(20, 10); resync {
		t.Error("since 20 == reset should not resync")
	}
	r.Append([]Entry{{TS: 21}})
	out, resync, next := r.Since(20, 10)
	if resync || len(out) != 1 || next != 21 {
		t.Errorf("after the reset: %v %v %d", out, resync, next)
	}
	// A second lap reports resync again for a cursor it lapped.
	for ts := uint64(22); ts < 40; ts++ {
		r.Append([]Entry{{TS: ts}})
	}
	if _, resync, _ := r.Since(21, 10); !resync {
		t.Error("a subscriber lapped after the reset was not told to resync")
	}
}

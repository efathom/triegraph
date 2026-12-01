package deltas

import (
	"context"
	"testing"
	"time"
	"unsafe"

	"triegraph/internal/kv"
)

// entries is n edge entries' worth of ring bytes.
func entries(n int) int { return n * EntryBytes }

func TestRingReplaysSinceAndSignalsResync(t *testing.T) {
	r := NewRing(entries(4))
	for ts := uint64(1); ts <= 6; ts++ {
		r.Append([]Entry{{TS: ts, Src: ts, Dst: ts + 1, EType: 3}})
	}
	// Room for 4: entries 1 and 2 are gone. Asking since 1 is a resync.
	out, resync, next := r.Since(1, entries(10))
	if !resync {
		t.Fatal("since predates the ring but no resync")
	}
	if len(out) != 4 || out[0].TS != 3 || next != 6 {
		t.Fatalf("after resync got %d entries from %d, next %d", len(out), out[0].TS, next)
	}
	// Since 2 is exactly the eviction edge: nothing after 2 was lost.
	if _, resync, _ := r.Since(2, entries(10)); resync {
		t.Error("since the newest evicted TS should not resync")
	}
	out, resync, next = r.Since(4, entries(10))
	if resync || len(out) != 2 || out[0].TS != 5 || next != 6 {
		t.Fatalf("since 4: %v %v %d", out, resync, next)
	}
	out, _, _ = r.Since(6, entries(10))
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

// A fresh ring replays everything from 0 without a resync, in order,
// across appends and buffer compaction.
func TestRingKeepsOrder(t *testing.T) {
	r := NewRing(entries(2000))
	var es []Entry
	for ts := uint64(1); ts <= 3000; ts++ {
		es = append(es, Entry{TS: ts})
	}
	r.Append(es[:1500])
	r.Append(es[1500:])
	out, resync, next := r.Since(1000, entries(10000))
	if resync || len(out) != 2000 || next != 3000 {
		t.Fatalf("got %d entries, resync %v, next %d", len(out), resync, next)
	}
	for i, e := range out {
		if e.TS != uint64(i+1001) {
			t.Fatalf("entry %d has TS %d", i, e.TS)
		}
	}
}

// Feature rows are variable size, so the bound is bytes: a ring of 4 KiB
// holds a handful of 400-byte rows, evicts the oldest, and a subscriber
// from before them is told to resync.
func TestTheRingIsBoundedInBytes(t *testing.T) {
	r := NewRing(4 << 10)
	for ts := uint64(1); ts <= 20; ts++ {
		r.Append([]Entry{{TS: ts, Kind: KindFeature, VID: ts, Row: make([]byte, 400)}})
		if r.Bytes() > 4<<10 {
			t.Fatalf("after %d rows the ring holds %d bytes, over its 4 KiB", ts, r.Bytes())
		}
	}
	out, resync, next := r.Since(0, 1<<20)
	if !resync {
		t.Error("since 0 after eviction did not resync")
	}
	want := (4 << 10) / (EntryBytes + 400)
	if len(out) != want || out[len(out)-1].TS != 20 || out[0].TS != uint64(20-want+1) || next != 20 {
		t.Fatalf("held %d entries (want the newest %d), first %d, next %d", len(out), want, out[0].TS, next)
	}
}

// One timestamp's entries are never split by the byte bound: the cursor
// is a TS, so a split batch would be skipped by the next call.
func TestSinceNeverSplitsATimestamp(t *testing.T) {
	r := NewRing(entries(16))
	r.Append([]Entry{{TS: 1, Src: 1}, {TS: 2, Src: 2}, {TS: 2, Src: 3}, {TS: 2, Src: 4}, {TS: 3, Src: 5}})
	out, _, next := r.Since(0, entries(2))
	if len(out) != 4 || next != 2 {
		t.Fatalf("got %d entries to %d, want all four through TS 2", len(out), next)
	}
	out, _, next = r.Since(next, entries(2))
	if len(out) != 1 || next != 3 {
		t.Fatalf("continuation: %v %d", out, next)
	}
}

// A close advances time on the partition without changing anything: L
// moves, nothing is held, and a reader caught up to L has missed nothing.
func TestNewestTSAdvancesWithoutEntries(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 50, NewestTS: 50})
	r := h.Ring(1)
	if got := r.NewestTS(); got != 50 {
		t.Fatalf("NewestTS = %d, want 50", got)
	}
	out, resync, next := r.Since(0, entries(10))
	if len(out) != 0 || resync {
		t.Fatalf("since 0 after a close: %v resync=%v; want nothing and no resync", out, resync)
	}
	if next != 50 {
		t.Errorf("next = %d, want 50: nothing at or before L can still arrive", next)
	}
}

// A ring born after history, or reset by a snapshot install, tells a
// subscriber from before that point to resync; one from at or after it
// is served normally.
func TestResetMarksEverythingBeforeItAsLost(t *testing.T) {
	r := NewRing(entries(8))
	r.Append([]Entry{{TS: 5}, {TS: 6}})
	r.Reset(20)
	if out, resync, _ := r.Since(0, entries(10)); !resync || len(out) != 0 {
		t.Fatalf("since 0 after a reset at 20: %v resync=%v; want resync and nothing held", out, resync)
	}
	if _, resync, _ := r.Since(19, entries(10)); !resync {
		t.Error("since 19 < reset 20 should resync")
	}
	if _, resync, _ := r.Since(20, entries(10)); resync {
		t.Error("since 20 == reset should not resync")
	}
	r.Append([]Entry{{TS: 21}})
	out, resync, next := r.Since(20, entries(10))
	if resync || len(out) != 1 || next != 21 {
		t.Errorf("after the reset: %v %v %d", out, resync, next)
	}
	// A second lap reports resync again for a cursor it lapped.
	for ts := uint64(22); ts < 40; ts++ {
		r.Append([]Entry{{TS: ts}})
	}
	if _, resync, _ := r.Since(21, entries(10)); !resync {
		t.Error("a subscriber lapped after the reset was not told to resync")
	}
}

// The bound counts what an entry really occupies, so a ring of edges is
// held to its bytes as honestly as a ring of feature rows.
func TestAnEntryCostsItsRealSize(t *testing.T) {
	if want := int(unsafe.Sizeof(Entry{})); EntryBytes != want {
		t.Fatalf("EntryBytes = %d, an Entry is %d bytes", EntryBytes, want)
	}
	e := Entry{Kind: KindFeature, Row: make([]byte, 400)}
	if got := e.cost(); got != EntryBytes+400 {
		t.Errorf("a 400-byte row costs %d, want %d", got, EntryBytes+400)
	}
}

// An entry larger than the whole ring cannot be held within the bound: it
// is dropped and its loss reported, like any eviction.
func TestAnEntryLargerThanTheRingIsDroppedAndLost(t *testing.T) {
	r := NewRing(entries(4))
	r.Append([]Entry{{TS: 1}})
	r.Append([]Entry{{TS: 2, Kind: KindFeature, Row: make([]byte, entries(8))}})
	if r.Bytes() > entries(4) {
		t.Fatalf("ring holds %d bytes over its %d", r.Bytes(), entries(4))
	}
	out, resync, next := r.Since(0, entries(10))
	if !resync || len(out) != 0 || next != 2 {
		t.Fatalf("since 0: %v resync=%v next=%d; want resync, nothing held, next 2", out, resync, next)
	}
	if _, resync, _ := r.Since(2, entries(10)); resync {
		t.Error("a cursor at the dropped entry should not resync")
	}
}

// A birth that cannot be dated loses everything before it; the first
// batch after it dates the loss, since every batch on a partition is
// newer than the last.
func TestAnUndatedResetIsDatedByTheNextBatch(t *testing.T) {
	h := NewHub(entries(8))
	h.Reset(1, Undated)
	r := h.Ring(1)
	if _, resync, _ := r.Since(1<<40, entries(10)); !resync {
		t.Fatal("an undated loss did not resync")
	}
	h.Apply(Batch{PID: 1, TS: 51, NewestTS: 51, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, 2, 0)}}})
	if got := r.EvictedTS(); got != 50 {
		t.Fatalf("EvictedTS after the first batch = %d, want 50", got)
	}
	if out, resync, _ := r.Since(50, entries(10)); resync || len(out) != 1 {
		t.Errorf("since 50: %v resync=%v; want entry 51, no resync", out, resync)
	}
	if _, resync, _ := r.Since(49, entries(10)); !resync {
		t.Error("since 49 should resync")
	}
	// A close dates it just the same.
	h.Reset(2, Undated)
	h.Apply(Batch{PID: 2, TS: 70, NewestTS: 70})
	if got := h.Ring(2).EvictedTS(); got != 69 {
		t.Errorf("EvictedTS after a close = %d, want 69", got)
	}
}

// A reset drops what it supersedes and keeps what landed after it: the
// apply listener is registered before the birth reset, so a batch between
// the two is already in the ring and must not vanish unreported.
func TestResetKeepsEntriesNewerThanIt(t *testing.T) {
	r := NewRing(entries(8))
	r.Append([]Entry{{TS: 5}, {TS: 6}, {TS: 21}})
	r.Reset(20)
	out, resync, next := r.Since(20, entries(10))
	if resync || len(out) != 1 || out[0].TS != 21 || next != 21 {
		t.Fatalf("since 20 after a reset at 20: %v resync=%v next=%d; want entry 21", out, resync, next)
	}
	if r.Bytes() != entries(1) {
		t.Errorf("ring holds %d bytes, want one entry's", r.Bytes())
	}
}

// A dated reset dates an undated loss: a ring born at 300 after an
// undated loss has lost everything through 300, so a cursor at 299 must
// resync, not be served the birth as if nothing happened.
func TestADatedResetDatesAnUndatedLoss(t *testing.T) {
	h := NewHub(entries(8))
	h.Reset(2, Undated)
	h.Apply(Batch{PID: 2, TS: 300, NewestTS: 300, Topology: &Topology{Kind: TopologyBorn, Other: 1, At: 1000}})
	r := h.Ring(2)
	if _, resync, _ := r.Since(299, entries(10)); !resync {
		t.Error("since 299 on a ring born at 300 after an undated loss did not resync")
	}
	if _, resync, _ := r.Since(300, entries(10)); resync {
		t.Error("since 300 should not resync")
	}
	if got := r.EvictedTS(); got != 300 {
		t.Errorf("EvictedTS = %d, want 300", got)
	}
}

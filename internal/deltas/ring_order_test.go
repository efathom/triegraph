package deltas

import (
	"testing"

	"triegraph/internal/kv"
)

// tss is the timestamps of es, in order.
func tss(es []Entry) []uint64 {
	out := make([]uint64, len(es))
	for i, e := range es {
		out[i] = e.TS
	}
	return out
}

// A direct transaction's commit lands its rows at commit_ts, which can be
// below entries other writes appended while its lock was held. L stays
// below the lock, so the ring holds the newer entry back, takes the late
// one in timestamp order, and a reader whose cursor never passed L sees
// both.
func TestALateEntryBelowNewerOnesIsStillDelivered(t *testing.T) {
	r := NewRing(entries(16))
	var seen []uint64
	cursor := uint64(0)
	read := func() {
		es, resync, next := r.Since(cursor, entries(16))
		if resync {
			t.Fatalf("Since(%d) reported a resync", cursor)
		}
		seen = append(seen, tss(es)...)
		cursor = next
	}
	r.apply([]Entry{{TS: 30, Src: 30}}, 20)
	read()
	if cursor > 20 {
		t.Fatalf("cursor = %d after an entry above L=20; it must not pass L", cursor)
	}
	r.apply([]Entry{{TS: 25, Src: 25}}, 20)
	read()
	if cursor > 20 {
		t.Fatalf("cursor = %d with L still 20", cursor)
	}
	r.advance(30)
	read()
	if len(seen) != 2 || seen[0] != 25 || seen[1] != 30 {
		t.Fatalf("reader saw %v, want [25 30]", seen)
	}
	if cursor != 30 {
		t.Errorf("cursor = %d, want 30 once L covers everything", cursor)
	}
}

func TestSinceWithholdsEntriesAboveL(t *testing.T) {
	r := NewRing(entries(16))
	r.apply([]Entry{{TS: 10}, {TS: 15}}, 12)
	es, _, next := r.Since(0, entries(16))
	if got := tss(es); len(got) != 1 || got[0] != 10 {
		t.Fatalf("Since(0) = %v, want [10]: 15 is above L=12", got)
	}
	if next != 12 {
		t.Errorf("next = %d, want L=12", next)
	}
	// Byte-bounded reads stop at L too.
	es, _, next = r.Since(0, 1)
	if got := tss(es); len(got) != 1 || got[0] != 10 || next != 12 {
		t.Errorf("Since(0, 1) = %v next %d, want [10] next 12", got, next)
	}
	r.advance(15)
	if es, _, next := r.Since(12, entries(16)); len(es) != 1 || es[0].TS != 15 || next != 15 {
		t.Errorf("after L=15: %v next %d, want [15] next 15", tss(es), next)
	}
}

// Append takes entries in any order; equal timestamps keep their arrival
// order, so an edge written then deleted in one batch stays that way.
func TestAppendOrdersEntriesAndKeepsArrivalOrderWithinATimestamp(t *testing.T) {
	r := NewRing(entries(16))
	r.Append([]Entry{{TS: 5, Src: 1}, {TS: 9, Src: 2}})
	r.Append([]Entry{{TS: 7, Src: 3}, {TS: 5, Src: 4}, {TS: 7, Src: 5}, {TS: 3, Src: 6}})
	es, _, _ := r.Since(0, entries(16))
	var srcs []uint64
	for _, e := range es {
		srcs = append(srcs, e.Src)
	}
	want := []uint64{6, 1, 4, 3, 5, 2}
	if len(srcs) != len(want) {
		t.Fatalf("got srcs %v (ts %v), want %v", srcs, tss(es), want)
	}
	for i := range want {
		if srcs[i] != want[i] {
			t.Fatalf("got srcs %v (ts %v), want %v", srcs, tss(es), want)
		}
	}
}

// Eviction still drops the oldest timestamp first after a late insert.
func TestEvictionAfterALateInsertDropsTheOldestTimestamp(t *testing.T) {
	r := NewRing(entries(3))
	r.apply([]Entry{{TS: 10}, {TS: 30}}, 10)
	r.apply([]Entry{{TS: 20}}, 10)
	r.apply([]Entry{{TS: 40}}, 40)
	es, resync, next := r.Since(10, entries(16))
	if got := tss(es); resync || len(got) != 3 || got[0] != 20 || got[1] != 30 || got[2] != 40 || next != 40 {
		t.Fatalf("Since(10) = %v resync %v next %d, want [20 30 40] no resync next 40", got, resync, next)
	}
	if r.EvictedTS() != 10 {
		t.Errorf("EvictedTS = %d, want 10", r.EvictedTS())
	}
}

// A direct commit's event carries, besides its rows, the lock deletes,
// counter writes and the primary's decision record. Only the rows are
// graph or feature changes.
func TestACommitsBookkeepingIsNotAChange(t *testing.T) {
	h := NewHub(entries(16))
	row := kv.AdjOutKey(1, 5, 3, 9, 0)
	h.Apply(Batch{PID: 1, TS: 42, NewestTS: 42, Ops: []kv.Op{
		{Key: row, Version: 42},
		{Key: kv.LockKey(1, row), Delete: true},
		{Key: kv.LockKey(1, kv.VertexPropKey(1, 5, 2)), Delete: true},
		{Key: kv.WriteKey(1, row, 42), Val: []byte{1}},
		{Key: kv.EdgeTypeCountKey(1, 3), Val: []byte{0, 0, 0, 0, 0, 0, 0, 1}},
	}})
	es, _, _ := h.Ring(1).Since(0, entries(16))
	if len(es) != 1 || es[0].Kind != KindEdge || es[0].Src != 5 || es[0].Dst != 9 || es[0].TS != 42 {
		t.Fatalf("entries = %+v, want only the edge 5->9 at 42", es)
	}
}

// A loss below one already dated leaves EvictedTS where it was; the loss
// count Since reports with it still moves, under the same lock, so a
// reader can tell a new loss from one it has already reported whatever
// lands between its reads.
func TestSinceCountsEveryLossEvenOneBelowEvictedTS(t *testing.T) {
	r := NewRing(entries(2))
	r.apply([]Entry{{TS: 40}}, 40)
	r.Reset(60)
	_, resync, next, before := r.SinceCountingLosses(40, entries(16))
	if !resync || next != 40 {
		t.Fatalf("after Reset(60): resync %v next %d, want resync at 40", resync, next)
	}
	r.apply([]Entry{{TS: 50}}, 40)
	r.apply([]Entry{{TS: 61}, {TS: 62}}, 40) // laps the ring: 50 is evicted
	if r.EvictedTS() != 60 {
		t.Fatalf("EvictedTS = %d, want 60 still", r.EvictedTS())
	}
	_, resync, _, after := r.SinceCountingLosses(40, entries(16))
	if !resync || after == before {
		t.Fatalf("resync %v, losses %d -> %d; want a resync with a new loss count", resync, before, after)
	}
	_, _, _, again := r.SinceCountingLosses(40, entries(16))
	if again != after {
		t.Errorf("losses moved %d -> %d with no new loss", after, again)
	}
}

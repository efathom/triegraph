package exec

import (
	"testing"

	"triegraph/internal/index"
)

func ringOf(t *testing.T, edges [][3]uint64) *index.Ring {
	t.Helper()
	var b index.RingBuilder
	for _, e := range edges {
		b.Add(e[0], uint16(e[2]), e[1])
	}
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

// allClean is the dirty predicate for a snapshot nobody has written since.
func allClean(uint64) bool { return false }

// A neighbour present only in the delta run must appear, merged in order
// with the snapshot's neighbours and without duplicates.
func TestTieredMergesDeltaOverSnapshot(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 10, 7}, {1, 30, 7}})
	delta := ringOf(t, [][3]uint64{{1, 20, 7}, {1, 30, 7}})
	src := NewTieredCursorSource(snap, delta, nil, []uint16{7}, allClean)
	c := src.Out(1)
	defer c.Close()
	var got []uint64
	for ; !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	want := []uint64{10, 20, 30}
	if len(got) != len(want) {
		t.Fatalf("merged Out(1) = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("merged Out(1) = %v, want %v", got, want)
		}
	}
}

// With no delta the tiered source behaves exactly like the snapshot.
func TestTieredWithoutDelta(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 10, 7}})
	src := NewTieredCursorSource(snap, nil, nil, []uint16{7}, allClean)
	c := src.Out(1)
	defer c.Close()
	if c.AtEnd() || c.Key() != 10 {
		t.Fatalf("Out(1) = %d (AtEnd=%v), want 10", c.Key(), c.AtEnd())
	}
}

// A vertex in neither tier falls through to Tier 2 so cold partitions
// stay correct (spec §4.3: "falling back to Tier 2 iterators").
func TestTieredFallsBackForColdVertices(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 10, 7}})
	fb := &countingSource{adj: map[uint64][]uint64{99: {7, 8}}}
	src := NewTieredCursorSource(snap, nil, fb, []uint16{7}, allClean)
	c := src.Out(99)
	defer c.Close()
	var got []uint64
	for ; !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	if len(got) != 2 {
		t.Errorf("cold vertex Out(99) = %v, want the fallback's [7 8]", got)
	}
	if fb.opened == 0 {
		t.Error("fallback was never consulted")
	}
}

// LTJ over the tiered source must equal brute force over the union.
func TestTieredIntersectionMatchesBruteForce(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 2, 7}, {1, 4, 7}, {3, 4, 7}, {3, 6, 7}})
	delta := ringOf(t, [][3]uint64{{1, 6, 7}, {3, 2, 7}})
	src := NewTieredCursorSource(snap, delta, nil, []uint16{7}, allClean)
	a, b := src.Out(1), src.Out(3)
	got := index.Collect([]index.Cursor{a, b})
	index.CloseAll([]index.Cursor{a, b})
	// union(1) = {2,4,6}; union(3) = {2,4,6}; intersection = {2,4,6}
	if len(got) != 3 || got[0] != 2 || got[1] != 4 || got[2] != 6 {
		t.Errorf("intersection = %v, want [2 4 6]", got)
	}
}

// A vertex written since the snapshot was built must be read from Tier 2,
// even though the snapshot still holds its old (now incomplete) run. This
// is the case an "all tiers empty" fallback rule gets wrong.
func TestTieredDirtyVertexReadsThroughToBadger(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 10, 7}})
	fb := &countingSource{adj: map[uint64][]uint64{1: {10, 11}}}
	dirty := func(vid uint64) bool { return vid == 1 }
	src := NewTieredCursorSource(snap, nil, fb, []uint16{7}, dirty)
	c := src.Out(1)
	defer c.Close()
	var got []uint64
	for ; !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	if len(got) != 2 || got[0] != 10 || got[1] != 11 {
		t.Errorf("dirty vertex Out(1) = %v, want [10 11] from Tier 2", got)
	}
}

// With no dirty predicate the source must not trust the snapshot at all.
func TestTieredWithoutDirtyPredicateUsesBadger(t *testing.T) {
	snap := ringOf(t, [][3]uint64{{1, 10, 7}})
	fb := &countingSource{adj: map[uint64][]uint64{1: {10, 11}}}
	src := NewTieredCursorSource(snap, nil, fb, []uint16{7}, nil)
	c := src.Out(1)
	defer c.Close()
	n := 0
	for ; !c.AtEnd(); c.Next() {
		n++
	}
	if n != 2 {
		t.Errorf("Out(1) yielded %d neighbours, want 2 (Badger is ground truth)", n)
	}
}

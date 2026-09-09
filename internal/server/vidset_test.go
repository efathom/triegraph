package server

import (
	"math/rand/v2"
	"testing"
)

func TestVIDSetCountsDistinctIDs(t *testing.T) {
	s := newVIDSet()
	for _, v := range []uint64{0, 1, 63, 64, 65535, 65536, 1 << 40} {
		if !s.add(v) {
			t.Errorf("add(%d) reported a duplicate on first insert", v)
		}
	}
	if got := s.len(); got != 7 {
		t.Fatalf("len = %d, want 7", got)
	}
	for _, v := range []uint64{0, 1, 63, 64, 65535, 65536, 1 << 40} {
		if s.add(v) {
			t.Errorf("add(%d) reported a new id on reinsert", v)
		}
	}
	if got := s.len(); got != 7 {
		t.Errorf("len = %d after duplicate inserts, want 7", got)
	}
}

// Bit addressing is where a chunked bitmap goes wrong: a word or bit
// index computed from the wrong operand aliases two ids onto one bit and
// undercounts silently. Compare against a map over a range that crosses
// several word and chunk boundaries.
func TestVIDSetMatchesAMapOverChunkBoundaries(t *testing.T) {
	s := newVIDSet()
	want := map[uint64]struct{}{}
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20000; i++ {
		v := uint64(r.IntN(3 * chunkBits))
		_, dup := want[v]
		if got := s.add(v); got == dup {
			t.Fatalf("add(%d) returned %v, want %v", v, got, !dup)
		}
		want[v] = struct{}{}
	}
	if s.len() != len(want) {
		t.Errorf("len = %d, want %d", s.len(), len(want))
	}
}

// A sparse set must not allocate per id: ids far apart share nothing, and
// the point of chunking is that they cost one chunk each rather than a
// bitmap spanning the gap.
func TestVIDSetIsSparse(t *testing.T) {
	s := newVIDSet()
	for i := uint64(0); i < 100; i++ {
		s.add(i * chunkBits * 1000)
	}
	if got := len(s.chunks); got != 100 {
		t.Errorf("%d chunks for 100 widely spaced ids, want 100", got)
	}
}

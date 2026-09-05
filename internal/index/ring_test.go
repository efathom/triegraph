package index

import (
	"math/rand/v2"
	"sort"
	"testing"
)

func buildRing(t *testing.T, edges [][3]uint64) *Ring {
	t.Helper()
	var b RingBuilder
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

func drainCursor(c Cursor) []uint64 {
	defer c.Close()
	var out []uint64
	for ; !c.AtEnd(); c.Next() {
		out = append(out, c.Key())
	}
	return out
}

// The Ring must answer both orderings from one structure (spec §4.3).
func TestRingServesBothOrderings(t *testing.T) {
	r := buildRing(t, [][3]uint64{{1, 5, 7}, {1, 3, 7}, {2, 3, 7}})
	if got := drainCursor(r.Out(1, 7)); len(got) != 2 || got[0] != 3 || got[1] != 5 {
		t.Errorf("Out(1) = %v, want [3 5]", got)
	}
	if got := drainCursor(r.In(3, 7)); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("In(3) = %v, want [1 2]", got)
	}
}

// Building with zero edges must not mmap the 64 MiB default arena: an
// empty snapshot is routine (a fresh partition), and a mapping per empty
// rebuild leaks address space until the Ring is closed.
func TestEmptyRingBuildsWithoutAnArena(t *testing.T) {
	var b RingBuilder
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.a != nil {
		t.Errorf("empty Build mapped a %d-byte arena for zero runs", r.a.Cap())
	}
	if r.Edges() != 0 {
		t.Errorf("Edges = %d, want 0", r.Edges())
	}
	if got := drainCursor(r.Out(1, 7)); len(got) != 0 {
		t.Errorf("Out on an empty ring = %v, want empty", got)
	}
	if got := drainCursor(r.In(1, 7)); len(got) != 0 {
		t.Errorf("In on an empty ring = %v, want empty", got)
	}
	r.Close() // idempotent, and a no-op without an arena
}

func TestRingSeparatesEdgeTypes(t *testing.T) {
	r := buildRing(t, [][3]uint64{{1, 5, 7}, {1, 9, 8}})
	if got := drainCursor(r.Out(1, 7)); len(got) != 1 || got[0] != 5 {
		t.Errorf("Out(1, type 7) = %v, want [5]", got)
	}
	if got := drainCursor(r.Out(1, 8)); len(got) != 1 || got[0] != 9 {
		t.Errorf("Out(1, type 8) = %v, want [9]", got)
	}
}

func TestRingCollapsesParallelEdges(t *testing.T) {
	r := buildRing(t, [][3]uint64{{1, 5, 7}, {1, 5, 7}, {1, 5, 7}, {1, 6, 7}})
	if got := drainCursor(r.Out(1, 7)); len(got) != 2 || got[0] != 5 || got[1] != 6 {
		t.Errorf("Out(1) = %v, want [5 6] — the cursor contract requires a set", got)
	}
}

func TestRingSeekIsMonotonic(t *testing.T) {
	r := buildRing(t, [][3]uint64{{1, 10, 7}, {1, 20, 7}, {1, 30, 7}, {1, 40, 7}})
	c := r.Out(1, 7)
	defer c.Close()
	c.Seek(25)
	if c.AtEnd() || c.Key() != 30 {
		t.Fatalf("Seek(25) landed at %d (AtEnd=%v), want 30", c.Key(), c.AtEnd())
	}
	c.Seek(100)
	if !c.AtEnd() {
		t.Error("Seek past the end did not exhaust the cursor")
	}
}

func TestRingUnknownSourceIsEmpty(t *testing.T) {
	r := buildRing(t, [][3]uint64{{1, 5, 7}})
	if got := drainCursor(r.Out(404, 7)); len(got) != 0 {
		t.Errorf("Out(unknown) = %v, want empty", got)
	}
}

// Property test: the Ring agrees with a brute-force adjacency map on a
// random graph (plan §1.2 rule 2).
func TestRingMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var edges [][3]uint64
	out := map[uint64]map[uint64]bool{}
	in := map[uint64]map[uint64]bool{}
	for i := 0; i < 4000; i++ {
		s := uint64(rng.IntN(200)) + 1
		d := uint64(rng.IntN(200)) + 1
		edges = append(edges, [3]uint64{s, d, 7})
		if out[s] == nil {
			out[s] = map[uint64]bool{}
		}
		if in[d] == nil {
			in[d] = map[uint64]bool{}
		}
		out[s][d] = true
		in[d][s] = true
	}
	r := buildRing(t, edges)
	for v := uint64(1); v <= 200; v++ {
		if got, want := drainCursor(r.Out(v, 7)), sortedKeys(out[v]); !equal(got, want) {
			t.Fatalf("Out(%d) = %v, want %v", v, got, want)
		}
		if got, want := drainCursor(r.In(v, 7)), sortedKeys(in[v]); !equal(got, want) {
			t.Fatalf("In(%d) = %v, want %v", v, got, want)
		}
	}
}

func sortedKeys(m map[uint64]bool) []uint64 {
	out := make([]uint64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func equal(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

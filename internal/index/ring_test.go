package index

import (
	"math/rand/v2"
	"runtime"
	"slices"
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

// OutRun must return exactly what the cursor yields, in the same order.
func TestRingOutRunMatchesCursor(t *testing.T) {
	var b RingBuilder
	b.Add(1, 7, 40)
	b.Add(1, 7, 20)
	b.Add(1, 7, 30)
	b.Add(1, 7, 20) // parallel edge: the Ring dedupes
	b.Add(2, 7, 99)
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var want []uint64
	c := r.Out(1, 7)
	for ; !c.AtEnd(); c.Next() {
		want = append(want, c.Key())
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	c.Close()

	v, ok := r.OutRun(1, 7)
	if !ok {
		t.Fatal("OutRun(1,7) not ok")
	}
	defer v.Release()
	if v.Len() != len(want) {
		t.Fatalf("Len = %d, want %d", v.Len(), len(want))
	}
	for i, w := range want {
		if got := v.At(i); got != w {
			t.Fatalf("At(%d) = %d, want %d", i, got, w)
		}
	}
	if n := r.OutRunLen(1, 7); n != len(want) {
		t.Fatalf("OutRunLen = %d, want %d", n, len(want))
	}
}

func TestRingOutRunAbsent(t *testing.T) {
	var b RingBuilder
	b.Add(1, 7, 2)
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	if _, ok := r.OutRun(1, 9); ok {
		t.Fatal("OutRun for an absent etype reported ok")
	}
	if _, ok := r.OutRun(5, 7); ok {
		t.Fatal("OutRun for an absent vertex reported ok")
	}
	if n := r.OutRunLen(5, 7); n != 0 {
		t.Fatalf("OutRunLen for an absent vertex = %d, want 0", n)
	}
}

// OutEdges counts deduplicated OUT runs only. Build emits a run for every
// key in both the out and the in map, so summing every run would give
// exactly twice this number -- and tau* scales as 1/sqrt(m), so a 2x error
// here is a sqrt(2) error in the push threshold.
func TestRingOutEdgesCountsOutRunsOnly(t *testing.T) {
	var b RingBuilder
	b.Add(1, 7, 2)
	b.Add(1, 7, 3)
	b.Add(1, 7, 3) // duplicate: deduped away
	b.Add(2, 7, 3)
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Distinct out-edges: 1->2, 1->3, 2->3 = 3.
	if got := r.OutEdges(); got != 3 {
		t.Fatalf("OutEdges = %d, want 3", got)
	}
	// Edges() answers "how many Adds", including the duplicate.
	if got := r.Edges(); got != 4 {
		t.Fatalf("Edges = %d, want 4 (raw Add count)", got)
	}
}

// A view holds the mapping alive past Ring.Close, and releasing it is what
// finally tears the mapping down.
func TestRingOutRunPinOutlivesClose(t *testing.T) {
	var b RingBuilder
	b.Add(1, 7, 2)
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	v, ok := r.OutRun(1, 7)
	if !ok {
		t.Fatal("OutRun not ok")
	}

	r.Close() // the view's pin must keep the mapping alive
	if got := v.At(0); got != 2 {
		t.Fatalf("read through a pinned view after Close: %d, want 2", got)
	}

	v.Release()
	if _, ok := r.OutRun(1, 7); ok {
		t.Fatal("OutRun succeeded after the last pin was released")
	}
	v.Release() // idempotent: must not panic with "unbalanced Unpin"
}

// The builder's memory is the binding constraint on snapshot size: a
// scale-10 rebuild (158M edges) allocated 18.8 GiB of Go heap against a
// final Ring of about a fifth that, because it held two
// map[uint64][]uint64 -- a map entry, a slice header and append slack per
// run -- plus intermediate slices, all live while the arena was mapped.
//
// This pins the shape that replaced it: one flat entry per direction per
// edge, and nothing per run until Build walks the sorted array. The bound
// is generous (48 bytes per edge against a designed 32) so that ordinary
// allocator behaviour does not fail it, and tight enough that
// reintroducing a per-run map or slice would.
func TestBuilderAllocationIsBoundedPerEdge(t *testing.T) {
	const edges = 200_000
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	var b RingBuilder
	b.Grow(edges)
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < edges; i++ {
		b.Add(uint64(r.IntN(edges)), uint16(i%4), uint64(r.IntN(edges)))
	}
	runtime.ReadMemStats(&after)

	held := after.HeapAlloc - before.HeapAlloc
	if perEdge := float64(held) / edges; perEdge > 48 {
		t.Errorf("builder holds %.1f bytes per edge before Build (%d edges, %d bytes); "+
			"the flat-entry shape should be about 32", perEdge, edges, held)
	}
	ring, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ring.Close()
}

// Grow is a hint, not a contract: a builder given the wrong hint, or none,
// must still produce exactly the same snapshot. Otherwise a caller whose
// edge counter is stale would silently build a different graph.
func TestGrowDoesNotChangeTheResult(t *testing.T) {
	edges := make([][3]uint64, 0, 400)
	r := rand.New(rand.NewPCG(3, 4))
	for i := 0; i < 400; i++ {
		edges = append(edges, [3]uint64{uint64(r.IntN(50)), uint64(r.IntN(50)), uint64(i % 3)})
	}
	build := func(hint int) []uint64 {
		var b RingBuilder
		if hint >= 0 {
			b.Grow(hint)
		}
		for _, e := range edges {
			b.Add(e[0], uint16(e[2]), e[1])
		}
		ring, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		defer ring.Close()
		var out []uint64
		for v := uint64(0); v < 50; v++ {
			for et := uint16(0); et < 3; et++ {
				out = append(out, drainCursor(ring.Out(v, et))...)
				out = append(out, drainCursor(ring.In(v, et))...)
			}
		}
		return out
	}
	none, exact, wrong := build(-1), build(400), build(7)
	if !slices.Equal(none, exact) {
		t.Error("Grow(exact) produced a different snapshot than no hint")
	}
	if !slices.Equal(none, wrong) {
		t.Error("Grow(too small) produced a different snapshot than no hint")
	}
}

// Add is called with the same edge twice by any caller that sees a
// duplicate adjacency row, and both directions of a self-loop land in the
// same run. Dedup happens at Build, so it must survive the sort rather
// than depending on insertion order.
func TestDuplicateAndSelfLoopEdges(t *testing.T) {
	var b RingBuilder
	b.Add(1, 7, 2)
	b.Add(1, 7, 2) // exact duplicate
	b.Add(3, 7, 3) // self-loop: out-run and in-run both hold 3
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got := drainCursor(r.Out(1, 7)); len(got) != 1 || got[0] != 2 {
		t.Errorf("Out(1,7) = %v, want [2] after a duplicate Add", got)
	}
	if got := drainCursor(r.In(2, 7)); len(got) != 1 || got[0] != 1 {
		t.Errorf("In(2,7) = %v, want [1]", got)
	}
	if got := drainCursor(r.Out(3, 7)); len(got) != 1 || got[0] != 3 {
		t.Errorf("Out(3,7) = %v, want [3] for a self-loop", got)
	}
	if got := drainCursor(r.In(3, 7)); len(got) != 1 || got[0] != 3 {
		t.Errorf("In(3,7) = %v, want [3] for a self-loop", got)
	}
}

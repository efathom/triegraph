package server

import (
	"math/rand/v2"
	"testing"

	"triegraph/internal/analytics"
	"triegraph/internal/exec"
	"triegraph/internal/index"
)

// ringFromGraph mirrors a MapGraph into a single-edge-type Ring.
//
// One edge type, and PowerLawGraph emits no parallel edges: both
// preconditions matter. The Ring deduplicates dsts while MapGraph counts
// every adjacency entry, so a fixture with parallel edges would make the
// two samplers legitimately disagree about out-degree and the equivalence
// assertion would be testing the fixture, not the code.
func ringFromGraph(t *testing.T, g analytics.MapGraph, n uint64) *index.Ring {
	t.Helper()
	var b index.RingBuilder
	for v := uint64(0); v < n; v++ {
		g.OutNeighbors(v, func(w uint64) bool {
			b.Add(v, 7, w)
			return true
		})
	}
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// THE load-bearing test of M3-4. The in-memory sampler and the
// storage-backed one must be indistinguishable to FORA: same seed, same
// estimates, bit for bit.
//
// This is M3-1's equivalence pattern -- prove two implementations
// identical, rather than each separately plausible. It depends on three
// things established earlier: sorted enumeration in both samplers (so an
// index names the same vertex), deterministic residue iteration (so the
// same seed draws the same walks), and matching out-degrees.
func TestSamplerEquivalenceInMemoryVersusStorage(t *testing.T) {
	// n = 20000 matches the recall gate (TestFORARecallAtTwentyMeetsTheExitGate
	// in internal/analytics/recall_test.go). It is not a stylistic choice: at
	// n=3000, Delta = Pf = 1/n made r_max large enough (~2.14e-5) that the
	// push phase touched only ~18 of 3000 vertices, so a subtly wrong
	// enumeration order or an off-by-one draw index that only bites at a
	// boundary (a last index, a particular degree, an evicted-and-reopened
	// run) would have a real chance of never being exercised. At n=20000,
	// r_max is ~2.9e-6 and the comparison surface is hundreds of vertices
	// wide -- measured below via FastPathHits.
	const n = uint64(20000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(17, 19)), int(n), 3)

	ring := ringFromGraph(t, g, n)
	defer ring.Close()

	// The fixture's preconditions, asserted rather than assumed: if these
	// counts differ, the graph has parallel edges and equivalence is not
	// expected to hold.
	if got, want := uint64(ring.OutEdges()), g.Edges(); got != want {
		t.Fatalf("ring has %d out-edges, MapGraph has %d: the fixture has parallel edges",
			got, want)
	}

	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{}, []uint16{7},
		func(uint64) bool { return false })

	mem := analytics.NewGraphSampler(g)
	defer mem.Close()
	// maxPins is deliberately small, not the production-scale default.
	// Distinct opens (measured: 29) comfortably exceed it, which forces
	// evictLocked to actually run: the least-recently-used pinned view
	// is released and, if touched again, re-opened from scratch. That
	// evict-and-reopen boundary is one of the four failure modes this
	// test exists to catch (see the package doc above evictLocked in
	// sampler.go) and is unreachable at a large cap no matter how much n
	// is raised, because distinct opens saturate around the graph's hub
	// set (push depth grows logarithmically in r_max, not proportionally
	// to n -- see the n=20000 comment above).
	const maxPins = 8
	sto := NewRingSampler(tiered, maxPins)
	defer sto.Close()

	cfg := analytics.SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5, Delta: 1.0 / float64(n), Pf: 1.0 / float64(n),
		Tuner: analytics.NewTuner(1.0),
	}
	// Vertex 0 is always dangling in PowerLawGraph: its attachment loop
	// starts at i = 1, so vertex 0 is only ever a target, never a source.
	// Under teleport-to-source a dangling src makes FORA return
	// essentially {0: 1.0} -- one entry -- which would make the
	// bit-identical comparison below trivially true and prove nothing.
	// n/2 is deterministic and guaranteed non-dangling.
	const src = n / 2

	memEst, memRes := analytics.FORA(mem, src, n, g.Edges(), cfg, rand.New(rand.NewPCG(23, 29)))
	stoEst, stoRes := analytics.FORA(sto, src, n, uint64(ring.OutEdges()), cfg, rand.New(rand.NewPCG(23, 29)))

	if err := sto.Err(); err != nil {
		t.Fatalf("storage sampler recorded: %v", err)
	}

	// Guard against a silent return to vacuousness: if the fixture ever
	// re-degenerates (e.g. src becomes dangling again), this test must
	// fail loudly rather than pass by comparing two near-empty maps.
	if mem.OutDegree(src) == 0 {
		t.Fatalf("src %d is dangling: the equivalence check would be vacuous", src)
	}
	// FORA's own estimate map is inherently sparse -- forward push plus
	// Monte Carlo only ever touch a local neighbourhood, by design -- so
	// this fixture (n=20000, edgesPerVertex=3, this seed/config) measures
	// 30 entries, not a large fraction of n. The threshold below is set
	// with headroom below that measured value but a full order of
	// magnitude above the single-entry map a dangling source degenerates
	// to (Correction 1): it is a real regression alarm for "the fixture
	// went dangling again", not a number chosen to just barely pass
	// today's measurement.
	const minEntries = 20
	if len(memEst) < minEntries {
		t.Fatalf("in-memory estimate has only %d entries, want at least %d: "+
			"the equivalence check would be near-vacuous", len(memEst), minEntries)
	}
	// Breadth, not just size: FastPathHits counts every open of a
	// zero-copy view, including a re-open after eviction, so at the small
	// maxPins below it runs far higher than the ~29 distinct vertices
	// touched -- measured 1118, since the walk phase keeps revisiting the
	// same hub set and each revisit past the cap is a fresh open. The
	// floor is still meaningful: it requires real, repeated pressure on
	// the sampler, not the ~18 opens the original n=3000 fixture gave
	// before this fix (with no eviction at all, since maxPins was 4096
	// there).
	const minFastPathHits = 20
	fastHits := sto.FastPathHits()
	if fastHits < minFastPathHits {
		t.Fatalf("FastPathHits = %d, want >= %d: the sampler code path was not "+
			"stressed broadly enough for this comparison to be meaningful", fastHits, minFastPathHits)
	}
	// Eviction must actually have fired, not merely been possible.
	// evictLocked runs only when len(pinned) > maxPins, so more distinct
	// opens than the cap forces at least one release-and-later-reopen --
	// the boundary where a memoized view is torn down and, if the vertex
	// is touched again, rebuilt from scratch. FastPathHits exceeding
	// maxPins is sufficient to prove this happened: it counts opens, and
	// at most maxPins runs can be pinned at once, so more opens than that
	// are only possible if some were released and reopened.
	if fastHits <= maxPins {
		t.Fatalf("FastPathHits = %d, maxPins = %d: eviction was expected to occur "+
			"(more opens than the pin cap allows) and did not -- the evict-and-reopen "+
			"path went unexercised", fastHits, maxPins)
	}
	// PinnedRuns must be back at or below the cap. evictLocked skips a run
	// an enumeration is currently reading, so the bound can be exceeded
	// transiently mid-push; by the time FORA has returned nothing is in use
	// and the cap must hold exactly.
	if got := sto.PinnedRuns(); got > maxPins {
		t.Fatalf("PinnedRuns = %d, want <= maxPins = %d: eviction failed to keep the "+
			"pinned set bounded", got, maxPins)
	}

	if memRes.RMax != stoRes.RMax {
		t.Fatalf("r_max differs: %g (%s) vs %g (%s)",
			memRes.RMax, memRes.RMaxSource, stoRes.RMax, stoRes.RMaxSource)
	}
	if memRes.PushEdges != stoRes.PushEdges || memRes.WalkSteps != stoRes.WalkSteps {
		t.Fatalf("work differs: push %d/%d, steps %d/%d",
			memRes.PushEdges, stoRes.PushEdges, memRes.WalkSteps, stoRes.WalkSteps)
	}
	if len(memEst) != len(stoEst) {
		t.Fatalf("%d scores in memory, %d over storage", len(memEst), len(stoEst))
	}
	for v, want := range memEst {
		if got := stoEst[v]; got != want {
			t.Fatalf("vertex %d: storage %v, memory %v (must be identical)", v, got, want)
		}
	}
	t.Logf("equivalent over %d vertices; fast-path hits = %d, pinned runs = %d (cap %d)",
		len(memEst), sto.FastPathHits(), sto.PinnedRuns(), maxPins)
}

// The same equivalence must hold when the storage side is forced onto the
// materialization path, because that is the path a multi-edge-type
// whole-graph PPR actually takes.
func TestSamplerEquivalenceForcedOntoMaterialization(t *testing.T) {
	// n = 20000, same rationale as the fast-path test above: a small n
	// makes r_max large and the comparison surface too narrow (a few dozen
	// vertices) for a subtly wrong enumeration order or an off-by-one draw
	// index to have a real chance of being exercised. Measured 49 entries
	// / 48 materialized runs at this n, taking ~22ms -- well under budget.
	const n = uint64(20000)
	g := analytics.PowerLawGraph(rand.New(rand.NewPCG(41, 43)), int(n), 3)

	ring := ringFromGraph(t, g, n)
	defer ring.Close()

	// The fixture's preconditions, asserted rather than assumed, same as
	// the fast-path test: if these counts differ, the graph has parallel
	// edges and equivalence is not expected to hold. The Ring deduplicates
	// dsts while MapGraph counts every adjacency entry.
	if got, want := uint64(ring.OutEdges()), g.Edges(); got != want {
		t.Fatalf("ring has %d out-edges, MapGraph has %d: the fixture has parallel edges",
			got, want)
	}

	// The fallback must actually know the graph: marking every vertex
	// dirty routes every Out() call to fallbackCursorTyped, i.e. to this
	// mapSource. An empty mapSource{} would make the dirty path read from
	// a source that knows nothing, and the test would compare two wrong
	// answers instead of proving equivalence.
	adj := map[uint64][]uint64{}
	for v := uint64(0); v < n; v++ {
		g.OutNeighbors(v, func(w uint64) bool { adj[v] = append(adj[v], w); return true })
	}

	// Marking every vertex dirty makes OutRun decline, so every vertex is
	// drained through the cursor and materialized.
	tiered := exec.NewTieredCursorSource(ring, nil, mapSource{out: adj}, []uint16{7},
		func(uint64) bool { return true })

	mem := analytics.NewGraphSampler(g)
	defer mem.Close()
	sto := NewRingSampler(tiered, 4096)
	defer sto.Close()

	cfg := analytics.SSPPRConfig{
		Alpha: 0.2, Epsilon: 0.5, Delta: 1.0 / float64(n), Pf: 1.0 / float64(n),
		Tuner: analytics.NewTuner(1.0),
	}
	// Same rationale as the fast-path test above: vertex 0 is always
	// dangling in PowerLawGraph, which would make this comparison
	// vacuous. n/2 is deterministic and guaranteed non-dangling.
	const src = n / 2

	memEst, _ := analytics.FORA(mem, src, n, g.Edges(), cfg, rand.New(rand.NewPCG(2, 3)))
	stoEst, _ := analytics.FORA(sto, src, n, uint64(ring.OutEdges()), cfg, rand.New(rand.NewPCG(2, 3)))

	if mem.OutDegree(src) == 0 {
		t.Fatalf("src %d is dangling: the equivalence check would be vacuous", src)
	}
	// See the fast-path test's comment for why the bar is set with headroom
	// below the measured value (49 entries here) rather than at a fixed
	// "meaningful" number: the point is to catch a return to the
	// single-entry dangling-source degeneracy, not to encode today's exact
	// count.
	const minEntries = 30
	if len(memEst) < minEntries {
		t.Fatalf("in-memory estimate has only %d entries, want at least %d: "+
			"the equivalence check would be near-vacuous", len(memEst), minEntries)
	}

	if got := sto.FastPathHits(); got != 0 {
		t.Fatalf("FastPathHits = %d, want 0: the test did not exercise materialization", got)
	}
	// FastPathHits is 0 here by design (every vertex is marked dirty), so
	// materialization needs its own breadth measure: MaterializedRuns
	// counts successful path-2 allocations. Measured 48 at this n/seed;
	// the floor below has headroom but still requires the materialization
	// path to have actually been stressed across a real number of
	// vertices, not just touched once or twice.
	const minMaterializedRuns = 30
	if got := sto.MaterializedRuns(); got < minMaterializedRuns {
		t.Fatalf("MaterializedRuns = %d, want >= %d: the materialization path was not "+
			"stressed broadly enough for this comparison to be meaningful", got, minMaterializedRuns)
	}
	if len(memEst) != len(stoEst) {
		t.Fatalf("%d scores in memory, %d over storage", len(memEst), len(stoEst))
	}
	for v, want := range memEst {
		if got := stoEst[v]; got != want {
			t.Fatalf("vertex %d: storage %v, memory %v", v, got, want)
		}
	}
	t.Logf("equivalent over %d vertices; materialized runs = %d",
		len(memEst), sto.MaterializedRuns())
}

package analytics

import (
	"math/rand/v2"
	"sort"
)

// NeighborSampler is FORA's whole view of the graph: enumeration for the
// push phase and O(1) amortized uniform draws for the walk phase.
//
// Both phases read the same object on purpose. An earlier design passed a
// GraphView for the push and a separate sampler for the walks, and a
// disagreement between their out-degrees is not an error anywhere -- it
// just silently biases the estimate. A hazard that quiet should be
// unrepresentable rather than documented.
//
// It carries OutNeighbors rather than embedding all of GraphView because
// FORA never traverses in-edges; requiring InNeighbors would make every
// sampler implement a method for WCC's benefit.
type NeighborSampler interface {
	// OutDegree is the size of the set SampleOut draws from and the number
	// of vertices OutNeighbors yields. All three must agree.
	OutDegree(v uint64) int

	// OutNeighbors enumerates v's out-neighbours in ASCENDING order, so an
	// index into this sequence names the same vertex as the same index into
	// a Ring run. yield returning false stops the iteration.
	OutNeighbors(v uint64, yield func(w uint64) bool)

	// SampleOut returns a uniformly drawn out-neighbour of v. ok is false
	// only when v is genuinely dangling -- never to report a failure, which
	// is what Err is for: FORA teleports to the source on !ok, so a failure
	// reported this way would land as extra mass at s.
	SampleOut(v uint64, rng *rand.Rand) (w uint64, ok bool)

	// Err reports the first failure, sticky and first-error-wins, matching
	// the pattern in internal/server/fragment.go.
	Err() error

	// Close releases every pin and arena the sampler acquired. Mandatory;
	// callers defer it, including on error paths.
	Close()
}

// WalkSampler is a NeighborSampler that can answer a whole alpha-terminated
// walk in one call, from walks pre-sampled over a snapshot.
//
// It is optional: FORA type-asserts for it and walks live when a sampler does
// not implement it, or when a call misses. That is the whole design -- an
// absent table and a stale one are indistinguishable to the caller, and both
// resolve to a live walk, so the fallback is correct by construction rather
// than by anyone remembering to check.
type WalkSampler interface {
	NeighborSampler
	// SampleWalk returns where one pre-sampled alpha-terminated walk from v
	// ended.
	//
	// alpha is passed rather than assumed: a table sampled at a different
	// termination probability estimates a different quantity, and nothing
	// downstream could tell. An implementation whose table disagrees MUST
	// report a miss.
	//
	// ok is false on a miss -- no table, no entry for v, a table that no
	// longer matches the graph, or an alpha it was not sampled at. A miss
	// must consume NOTHING from rng: FORA's live walk is bit-reproducible
	// from its seed, and a miss that drew first would shift every subsequent
	// walk on a graph that merely lacked a cache.
	SampleWalk(v uint64, alpha float64, rng *rand.Rand) (endpoint uint64, ok bool)
}

// GraphSampler adapts any GraphView to NeighborSampler by materializing a
// sorted copy of each vertex's out-adjacency on first touch.
//
// It is the test and single-process implementation. The sort is not
// optional: Ring runs are sorted, so a sampler that enumerated in insertion
// order would map the same index to a different vertex and break the
// storage/in-memory equivalence test.
type GraphSampler struct {
	g      GraphView
	sorted map[uint64][]uint64
}

func NewGraphSampler(g GraphView) *GraphSampler {
	return &GraphSampler{g: g, sorted: map[uint64][]uint64{}}
}

func (s *GraphSampler) run(v uint64) []uint64 {
	if r, ok := s.sorted[v]; ok {
		return r
	}
	var r []uint64
	s.g.OutNeighbors(v, func(w uint64) bool { r = append(r, w); return true })
	sort.Slice(r, func(i, j int) bool { return r[i] < r[j] })
	s.sorted[v] = r
	return r
}

func (s *GraphSampler) OutDegree(v uint64) int { return len(s.run(v)) }

func (s *GraphSampler) OutNeighbors(v uint64, yield func(w uint64) bool) {
	for _, w := range s.run(v) {
		if !yield(w) {
			return
		}
	}
}

func (s *GraphSampler) SampleOut(v uint64, rng *rand.Rand) (uint64, bool) {
	r := s.run(v)
	if len(r) == 0 {
		return 0, false
	}
	return r[rng.IntN(len(r))], true
}

func (s *GraphSampler) Err() error { return nil }
func (s *GraphSampler) Close()     {}

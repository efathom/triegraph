package exec

import "triegraph/internal/index"

// SamplingCursorSource is a CursorSource that can also hand out a
// random-access view of a vertex's out-adjacency, for O(1) uniform
// neighbour draws (spec §10.2). It is optional: a source that cannot do
// this simply does not implement it, and callers materialize instead.
// TypedRunView is one edge type's run of a vertex's out-adjacency.
type TypedRunView struct {
	EType uint16
	View  *index.RunView
}

// MultiRunSource is a SamplingCursorSource that can also answer with one
// run PER EDGE TYPE, for a caller that wants every edge with its type
// rather than the deduplicated union: a neighbour sampler treats an edge
// of each type as its own edge, the way the graph holds them.
type MultiRunSource interface {
	// OutRuns views vid's out-adjacency, one run per type in ascending
	// type order, empty types omitted. ok is false when the snapshot
	// alone cannot answer (no snapshot, a dirty vertex, a delta overlap);
	// ok with no runs is a vertex the snapshot proves has no edges.
	OutRuns(vid uint64, types []uint16) ([]TypedRunView, bool)
}

type SamplingCursorSource interface {
	CursorSource
	// OutRun views vid's out-adjacency over the source's configured edge
	// types. ok is false whenever the source cannot answer with a single
	// contiguous, already-deduplicated run.
	OutRun(vid uint64) (*index.RunView, bool)
	// OutRunTyped restricts the request to types; empty means the source's
	// configured union, the same rule OutTyped uses. The M3-6 procedure
	// surface passes relTypes here, and without it a typed PPR query would
	// have no route to the fast path.
	OutRunTyped(vid uint64, types []uint16) (*index.RunView, bool)
}

var _ SamplingCursorSource = (*TieredCursorSource)(nil)

// OutRun views vid's out-adjacency over the configured edge types.
func (s *TieredCursorSource) OutRun(vid uint64) (*index.RunView, bool) {
	return s.OutRunTyped(vid, s.etypes)
}

// OutRunTyped answers only when the SNAPSHOT ALONE holds the complete,
// already-deduplicated answer in ONE run. It declines otherwise, and each
// reason is a case where a view would be wrong rather than merely slow:
//
//   - No snapshot, or no dirty oracle: nothing to view, or no way to know
//     whether what is there is complete.
//   - A dirty vertex: it has been written since the snapshot was built, so
//     the snapshot's run is stale. This is checked FIRST, before touching
//     the Ring at all.
//   - The delta run also holds this vertex: the answer spans two runs.
//   - More than one edge type contributes: merging them requires dedup,
//     because the tiered cursor collapses a neighbour reachable by two
//     types into one. A concatenated view would draw it twice and weight
//     it double -- and FORA would then disagree with the cursor about what
//     the graph is.
func (s *TieredCursorSource) OutRunTyped(vid uint64, types []uint16) (*index.RunView, bool) {
	if s.snapshot == nil || s.dirty == nil || s.dirty(vid) {
		return nil, false
	}
	if len(types) == 0 {
		types = s.etypes
	}
	var only uint16
	found := 0
	for _, et := range types {
		if s.delta != nil && s.delta.OutRunLen(vid, et) > 0 {
			return nil, false
		}
		if s.snapshot.OutRunLen(vid, et) > 0 {
			found++
			if found > 1 {
				return nil, false
			}
			only = et
		}
	}
	if found == 0 {
		// Not dirty, not in the delta, nothing in the snapshot: the vertex
		// has no out-edges of these types, and the snapshot alone proves
		// it. Answering so saves a store cursor per leaf, which a sampling
		// hop opens by the tens of thousands.
		return index.EmptyRunView(), true
	}
	return s.snapshot.OutRun(vid, only)
}

var _ MultiRunSource = (*TieredCursorSource)(nil)

// OutRuns implements MultiRunSource with the same refusals as
// OutRunTyped, minus the single-type one: several types are the point.
func (s *TieredCursorSource) OutRuns(vid uint64, types []uint16) ([]TypedRunView, bool) {
	if s.snapshot == nil || s.dirty == nil || s.dirty(vid) {
		return nil, false
	}
	if len(types) == 0 {
		types = s.etypes
	}
	var out []TypedRunView
	for _, et := range types {
		if s.delta != nil && s.delta.OutRunLen(vid, et) > 0 {
			for _, r := range out {
				r.View.Release()
			}
			return nil, false
		}
		if s.snapshot.OutRunLen(vid, et) == 0 {
			continue
		}
		v, ok := s.snapshot.OutRun(vid, et)
		if !ok {
			for _, r := range out {
				r.View.Release()
			}
			return nil, false
		}
		out = append(out, TypedRunView{EType: et, View: v})
	}
	return out, true
}

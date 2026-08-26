package plan

import (
	"triegraph/internal/kv"
)

// Stats supplies the cardinalities the cost model reasons over (spec §4.4).
// All values are float64 so estimation arithmetic never needs a cast, and
// unknowns return a positive default rather than zero — a zero would make
// an unrecorded label look like the rarest anchor in the query.
type Stats interface {
	LabelCount(label uint16) float64
	EdgeTypeCount(etype uint16) float64
	AvgOutDegree(etype uint16) float64
	AvgInDegree(etype uint16) float64
	TotalVertices() float64
}

// defaultCardinality is what an unrecorded statistic reports. It is
// deliberately large: an unknown is assumed common, so the planner prefers
// an anchor it has real evidence about.
const defaultCardinality = 1e6

// KVStats reads the per-partition counters written by core/kv.
type KVStats struct {
	labels   map[uint16]float64
	etypes   map[uint16]float64
	outSrc   map[uint16]float64 // distinct vertices with an out-edge of this type
	inSrc    map[uint16]float64 // distinct vertices with an in-edge of this type
	vertices float64
}

func NewKVStats(x *kv.Txn, pid uint32) (*KVStats, error) {
	s := &KVStats{
		labels: map[uint16]float64{}, etypes: map[uint16]float64{},
		outSrc: map[uint16]float64{}, inSrc: map[uint16]float64{},
	}
	// Label counts are per (vertex, label), so a multi-label vertex is
	// counted once per label. The vertex total therefore comes from the
	// vertex-id counter, not from summing them — summing over-counts
	// multi-label vertices and misses unlabelled ones entirely.
	if err := x.ForEachLabelCount(pid, func(label uint16, n uint64) error {
		s.labels[label] = float64(n)
		return nil
	}); err != nil {
		return nil, err
	}
	// The vertex-id counter is the authority when writes went through the
	// allocator. A vertex created with an explicit id does not bump it, so
	// the largest label count is used as a floor: both are lower bounds on
	// the true population, and the larger one is the better estimate.
	n, err := x.VertexCount(pid)
	if err != nil {
		return nil, err
	}
	s.vertices = float64(n)
	for _, c := range s.labels {
		if c > s.vertices {
			s.vertices = c
		}
	}
	if err := x.ForEachEdgeTypeCount(pid, func(etype uint16, n uint64) error {
		s.etypes[etype] = float64(n)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := x.ForEachOutSourceCount(pid, func(etype uint16, n uint64) error {
		s.outSrc[etype] = float64(n)
		return nil
	}); err != nil {
		return nil, err
	}
	return s, x.ForEachInSourceCount(pid, func(etype uint16, n uint64) error {
		s.inSrc[etype] = float64(n)
		return nil
	})
}

func (s *KVStats) LabelCount(l uint16) float64 {
	if n, ok := s.labels[l]; ok {
		return n
	}
	return defaultCardinality
}

func (s *KVStats) EdgeTypeCount(e uint16) float64 {
	if n, ok := s.etypes[e]; ok {
		return n
	}
	return defaultCardinality
}

func (s *KVStats) TotalVertices() float64 {
	if s.vertices > 0 {
		return s.vertices
	}
	return defaultCardinality
}

// AvgOutDegree is edges-of-type divided by the number of vertices that
// actually have an out-edge of that type — the fan-out an Expand along this
// direction will see, not the fan-out averaged over vertices that have no
// such edge at all.
//
// The source counts come from the snapshot rebuild. Without one the two
// directions fall back to edges/vertices, which is symmetric and therefore
// gives the direction rule nothing to choose on; that is a weaker plan, not
// a wrong one.
func (s *KVStats) AvgOutDegree(e uint16) float64 { return s.degree(e, s.outSrc) }

// AvgInDegree is the same ratio over the in-direction, which is what makes
// a skewed relationship (many Persons, few Countries) expandable from the
// cheap end.
func (s *KVStats) AvgInDegree(e uint16) float64 { return s.degree(e, s.inSrc) }

func (s *KVStats) degree(e uint16, src map[uint16]float64) float64 {
	edges := s.EdgeTypeCount(e)
	if n, ok := src[e]; ok && n > 0 {
		return edges / n
	}
	return edges / s.TotalVertices()
}

// StaticStats is a hand-built Stats for planner tests.
type StaticStats struct {
	Labels   map[uint16]float64
	ETypes   map[uint16]float64
	OutDeg   map[uint16]float64
	InDeg    map[uint16]float64
	Vertices float64
}

func (s StaticStats) LabelCount(l uint16) float64    { return lookup(s.Labels, l) }
func (s StaticStats) EdgeTypeCount(e uint16) float64 { return lookup(s.ETypes, e) }
func (s StaticStats) AvgOutDegree(e uint16) float64  { return lookup(s.OutDeg, e) }
func (s StaticStats) AvgInDegree(e uint16) float64   { return lookup(s.InDeg, e) }

func (s StaticStats) TotalVertices() float64 {
	if s.Vertices > 0 {
		return s.Vertices
	}
	return defaultCardinality
}

func lookup(m map[uint16]float64, k uint16) float64 {
	if n, ok := m[k]; ok {
		return n
	}
	return defaultCardinality
}

var (
	_ Stats = (*KVStats)(nil)
	_ Stats = StaticStats{}
)

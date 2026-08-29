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

// Counters is the raw, additive form of a partition's statistics.
//
// Counts add across partitions; ratios do not. Summing per-partition average
// degrees would weight a partition holding ten vertices the same as one
// holding ten million, so the derived quantities are computed once, over the
// merged whole — which is what StatsOf does.
//
// This type exists because the counters kv writes are PER PARTITION. A
// planner reading a single partition's copy chooses anchors and expansion
// directions from a fraction of the graph, and does it silently: a badly
// chosen anchor still returns the right rows, just after reading far more of
// the graph than it needed to.
type Counters struct {
	Labels   map[uint16]uint64 // vertices carrying each label
	ETypes   map[uint16]uint64 // edges of each type
	OutSrc   map[uint16]uint64 // distinct vertices with an out-edge of the type
	InSrc    map[uint16]uint64 // distinct vertices with an in-edge of the type
	Vertices uint64
}

func NewCounters() Counters {
	return Counters{
		Labels: map[uint16]uint64{}, ETypes: map[uint16]uint64{},
		OutSrc: map[uint16]uint64{}, InSrc: map[uint16]uint64{},
	}
}

// Merge adds another partition's counters into this one.
func (c *Counters) Merge(o Counters) {
	if c.Labels == nil {
		*c = NewCounters()
	}
	for k, v := range o.Labels {
		c.Labels[k] += v
	}
	for k, v := range o.ETypes {
		c.ETypes[k] += v
	}
	for k, v := range o.OutSrc {
		c.OutSrc[k] += v
	}
	for k, v := range o.InSrc {
		c.InSrc[k] += v
	}
	c.Vertices += o.Vertices
}

// ReadCounters reads one partition's counters from the store.
func ReadCounters(x *kv.Txn, pid uint32) (Counters, error) {
	c := NewCounters()
	// Label counts are per (vertex, label), so a multi-label vertex is
	// counted once per label. The vertex total therefore comes from the
	// vertex-id counter, not from summing them — summing over-counts
	// multi-label vertices and misses unlabelled ones entirely.
	if err := x.ForEachLabelCount(pid, func(label uint16, n uint64) error {
		c.Labels[label] = n
		return nil
	}); err != nil {
		return Counters{}, err
	}
	n, err := x.VertexCount(pid)
	if err != nil {
		return Counters{}, err
	}
	c.Vertices = n
	if err := x.ForEachEdgeTypeCount(pid, func(etype uint16, n uint64) error {
		c.ETypes[etype] = n
		return nil
	}); err != nil {
		return Counters{}, err
	}
	if err := x.ForEachOutSourceCount(pid, func(etype uint16, n uint64) error {
		c.OutSrc[etype] = n
		return nil
	}); err != nil {
		return Counters{}, err
	}
	if err := x.ForEachInSourceCount(pid, func(etype uint16, n uint64) error {
		c.InSrc[etype] = n
		return nil
	}); err != nil {
		return Counters{}, err
	}
	return c, nil
}

// StatsOf turns merged counters into the cost model's view.
//
// The vertex-id counter is the authority when writes went through the
// allocator. A vertex created with an explicit id does not bump it, so the
// largest label count is used as a floor: both are lower bounds on the true
// population, and the larger one is the better estimate.
func StatsOf(c Counters) *KVStats {
	s := &KVStats{
		labels: map[uint16]float64{}, etypes: map[uint16]float64{},
		outSrc: map[uint16]float64{}, inSrc: map[uint16]float64{},
	}
	for k, v := range c.Labels {
		s.labels[k] = float64(v)
	}
	for k, v := range c.ETypes {
		s.etypes[k] = float64(v)
	}
	for k, v := range c.OutSrc {
		s.outSrc[k] = float64(v)
	}
	for k, v := range c.InSrc {
		s.inSrc[k] = float64(v)
	}
	s.vertices = float64(c.Vertices)
	for _, n := range s.labels {
		if n > s.vertices {
			s.vertices = n
		}
	}
	return s
}

// NewKVStats reads ONE partition's counters. It is the single-node path;
// a cluster sums ReadCounters over the directory and calls StatsOf.
func NewKVStats(x *kv.Txn, pid uint32) (*KVStats, error) {
	c, err := ReadCounters(x, pid)
	if err != nil {
		return nil, err
	}
	return StatsOf(c), nil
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

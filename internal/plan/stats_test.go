package plan

import (
	"testing"

	"triegraph/internal/kv"
)

func TestKVStatsReportsRecordedCardinalities(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	const pid = uint32(1)
	const person, city = uint16(1), uint16(2)
	const knows = uint16(7)
	if err := s.Update(func(x *kv.Txn) error {
		for v := uint64(1); v <= 100; v++ {
			if err := x.CreateVertex(pid, v, []uint16{person}); err != nil {
				return err
			}
		}
		for v := uint64(200); v <= 209; v++ {
			if err := x.CreateVertex(pid, v, []uint16{city}); err != nil {
				return err
			}
		}
		// 300 KNOWS edges over 100 people => avg out-degree 3.
		for v := uint64(1); v <= 100; v++ {
			for k := uint64(0); k < 3; k++ {
				if err := x.SetEdgeLocal(pid, v, knows, (v+k)%100+1, k, nil); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.ViewAt(0, func(x *kv.Txn) error {
		st, err := NewKVStats(x, pid)
		if err != nil {
			return err
		}
		if got := st.LabelCount(person); got != 100 {
			t.Errorf("LabelCount(Person) = %v, want 100", got)
		}
		if got := st.LabelCount(city); got != 10 {
			t.Errorf("LabelCount(City) = %v, want 10", got)
		}
		if got := st.EdgeTypeCount(knows); got != 300 {
			t.Errorf("EdgeTypeCount(KNOWS) = %v, want 300", got)
		}
		if got := st.AvgOutDegree(knows); got < 2.5 || got > 3.5 {
			t.Errorf("AvgOutDegree(KNOWS) = %v, want ~3", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// An unrecorded label must not read as zero: a zero cardinality would make
// the cost model treat it as the rarest possible anchor and always pick it.
func TestUnknownLabelCountIsNotZero(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		st, err := NewKVStats(x, 1)
		if err != nil {
			return err
		}
		if got := st.LabelCount(99); got <= 0 {
			t.Errorf("LabelCount(unknown) = %v, want a positive default", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Counters are ADDITIVE across partitions, which is the whole reason they
// exist as a separate type from KVStats: a cluster sums them and derives the
// ratios once, over the whole graph. Summing the ratios instead would weight
// a partition holding ten vertices the same as one holding ten million.
func TestCountersMergeSumsEveryFamily(t *testing.T) {
	a := NewCounters()
	a.Labels[1], a.Labels[2] = 10, 3
	a.ETypes[7] = 100
	a.OutSrc[7], a.InSrc[7] = 20, 5
	a.Vertices = 40

	b := NewCounters()
	b.Labels[2], b.Labels[3] = 4, 9
	b.ETypes[7], b.ETypes[8] = 50, 1
	b.OutSrc[7], b.InSrc[7] = 5, 5
	b.Vertices = 60

	a.Merge(b)

	for _, tc := range []struct {
		name string
		got  uint64
		want uint64
	}{
		{"label 1 (only in a)", a.Labels[1], 10},
		{"label 2 (in both)", a.Labels[2], 7},
		{"label 3 (only in b)", a.Labels[3], 9},
		{"etype 7", a.ETypes[7], 150},
		{"etype 8", a.ETypes[8], 1},
		{"out sources", a.OutSrc[7], 25},
		{"in sources", a.InSrc[7], 10},
		{"vertices", a.Vertices, 100},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, tc.got, tc.want)
		}
	}
}

// Merging into a zero-value Counters must work: the fan-out starts from one
// and adds each partition's answer, and a nil map would panic on the first.
func TestCountersMergeIntoAZeroValue(t *testing.T) {
	var c Counters
	other := NewCounters()
	other.Labels[1] = 5
	other.Vertices = 5
	c.Merge(other)
	if c.Labels[1] != 5 || c.Vertices != 5 {
		t.Fatalf("merging into a zero Counters lost data: %+v", c)
	}
}

// The derived ratios must come from the SUM, not from any one partition.
// This is the defect in miniature: two partitions each holding half the
// graph, where reading one alone makes the rare label look ten times rarer
// than it is and the average degree twice what it is.
func TestStatsOfDerivesRatiosFromTheWholeGraph(t *testing.T) {
	half := NewCounters()
	half.Labels[1] = 500
	half.ETypes[7] = 1000
	half.OutSrc[7] = 500
	half.Vertices = 500

	one := StatsOf(half)
	if got := one.LabelCount(1); got != 500 {
		t.Fatalf("single partition label count = %v, want 500", got)
	}

	both := NewCounters()
	both.Merge(half)
	both.Merge(half)
	all := StatsOf(both)

	if got := all.LabelCount(1); got != 1000 {
		t.Errorf("summed label count = %v, want 1000", got)
	}
	if got := all.TotalVertices(); got != 1000 {
		t.Errorf("summed vertices = %v, want 1000", got)
	}
	// edges/out-sources is 2000/1000, the same ratio as 1000/500 — degree is
	// scale-invariant when both halves are alike, which is exactly why it
	// must be derived after summing rather than averaged.
	if got := all.AvgOutDegree(7); got != 2 {
		t.Errorf("summed average out-degree = %v, want 2", got)
	}
}

// The vertex population is a floor, not a sum of label counts: a multi-label
// vertex appears in several label counts and an unlabelled one in none. When
// the id counter under-reports (a vertex created with an explicit id does not
// bump it), the largest label count is the better lower bound.
func TestStatsOfFloorsVerticesAtTheLargestLabel(t *testing.T) {
	c := NewCounters()
	c.Labels[1] = 900
	c.Vertices = 100 // the allocator saw only 100 of them
	if got := StatsOf(c).TotalVertices(); got != 900 {
		t.Errorf("TotalVertices = %v, want the 900 floor from the label count", got)
	}
}

// An unrecorded edge type must not read as zero. Zero would make an unknown
// relationship look like the cheapest thing in the query to expand.
func TestUnknownEdgeTypeCountIsNotZero(t *testing.T) {
	s := StatsOf(NewCounters())
	if got := s.EdgeTypeCount(42); got <= 0 {
		t.Errorf("EdgeTypeCount of an unrecorded type = %v, want a positive default", got)
	}
	if got := s.LabelCount(42); got <= 0 {
		t.Errorf("LabelCount of an unrecorded label = %v, want a positive default", got)
	}
	if got := s.TotalVertices(); got <= 0 {
		t.Errorf("TotalVertices of an empty graph = %v, want a positive default", got)
	}
}

// Without per-direction source counts, both directions fall back to
// edges/vertices — symmetric, so the direction rule has nothing to choose
// on. That is a weaker plan, not a wrong one, and the fallback must not
// divide by zero.
func TestAvgDegreeFallsBackWhenSourceCountsAreMissing(t *testing.T) {
	c := NewCounters()
	c.ETypes[7] = 500
	c.Vertices = 100
	s := StatsOf(c)
	if got := s.AvgOutDegree(7); got != 5 {
		t.Errorf("AvgOutDegree fallback = %v, want edges/vertices = 5", got)
	}
	if s.AvgInDegree(7) != s.AvgOutDegree(7) {
		t.Error("the fallback is not symmetric, so the direction rule would act on noise")
	}
}

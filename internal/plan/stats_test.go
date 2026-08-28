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

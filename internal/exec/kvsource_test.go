package exec

import (
	"testing"

	"triegraph/internal/kv"
)

func loadGraph(t *testing.T, edges [][3]uint64) *kv.Store {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Update(func(x *kv.Txn) error {
		for _, e := range edges {
			if err := x.SetEdgeLocal(1, e[0], uint16(e[2]), e[1], 0, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestKVCursorSourceReadsBothDirections(t *testing.T) {
	s := loadGraph(t, [][3]uint64{{1, 2, 7}, {1, 3, 7}, {4, 2, 7}})
	src := NewKVCursorSource(s, 0, 1, []uint16{7})
	defer src.Close()

	out := src.Out(1)
	defer out.Close()
	var got []uint64
	for ; !out.AtEnd(); out.Next() {
		got = append(got, out.Key())
	}
	if len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Errorf("Out(1) = %v, want [2 3]", got)
	}

	in := src.In(2)
	defer in.Close()
	got = got[:0]
	for ; !in.AtEnd(); in.Next() {
		got = append(got, in.Key())
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 4 {
		t.Errorf("In(2) = %v, want [1 4]", got)
	}
}

// Several edge types merge into one cursor, still strictly increasing.
func TestKVCursorSourceMergesEdgeTypes(t *testing.T) {
	s := loadGraph(t, [][3]uint64{{1, 5, 7}, {1, 3, 8}, {1, 5, 8}})
	src := NewKVCursorSource(s, 0, 1, []uint16{7, 8})
	defer src.Close()
	c := src.Out(1)
	defer c.Close()
	var got []uint64
	for ; !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	if len(got) != 2 || got[0] != 3 || got[1] != 5 {
		t.Errorf("merged Out(1) = %v, want [3 5] (5 appears under both types)", got)
	}
}

func TestKVCursorSourceIntegratesWithOperators(t *testing.T) {
	s := loadGraph(t, [][3]uint64{{1, 2, 7}, {2, 3, 7}, {1, 3, 7}})
	src := NewKVCursorSource(s, 0, 1, []uint16{7})
	defer src.Close()
	// (a)-[]->(b) with a bound to 1
	op := NewProduce(NewExpand(NewVertexScan("a", []uint64{1}), src, "a", "b"), []string{"a", "b"})
	defer op.Close()
	n := 0
	for op.Next() {
		n++
	}
	if op.Err() != nil {
		t.Fatal(op.Err())
	}
	if n != 2 {
		t.Errorf("rows = %d, want 2", n)
	}
}

func TestPropertyRoundTrip(t *testing.T) {
	s := loadGraph(t, nil)
	for _, want := range []Value{Int(42), Str("Alice"), Float(1.5), Bool(true), Null()} {
		if err := s.Update(func(x *kv.Txn) error {
			return x.Set(kv.VertexPropKey(1, 9, 3), EncodeValue(want))
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.ViewAt(0, func(x *kv.Txn) error {
			got, err := NewKVPropertySource(x, 1).Prop(9, 3)
			if err != nil {
				return err
			}
			if Compare(got, want) != 0 {
				t.Errorf("property round-trip: got %v want %v", got, want)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A property that was never written reads as null, not an error.
func TestMissingPropertyIsNull(t *testing.T) {
	s := loadGraph(t, nil)
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		got, err := NewKVPropertySource(x, 1).Prop(404, 1)
		if err != nil {
			return err
		}
		if !got.IsNull() {
			t.Errorf("missing property = %v, want null", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

package kv

import (
	"errors"
	"testing"
)

func openM5(t *testing.T, managed bool) *Store {
	t.Helper()
	s, err := Open(Options{InMemory: true, Managed: managed})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestLatestVersionSeesTombstones(t *testing.T) {
	s := openM5(t, true)
	key := VertexPropKey(1, 7, 1)
	if err := s.ApplyOpsAt(10, []Op{{Key: key, Val: []byte{1}}}); err != nil {
		t.Fatal(err)
	}
	latest := func() (uint64, bool) {
		var ts uint64
		var found bool
		if err := s.ViewAt(0, func(x *Txn) (err error) {
			ts, found, err = x.LatestVersion(key)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ts, found
	}
	if ts, ok := latest(); !ok || ts != 10 {
		t.Fatalf("after set: ts=%d found=%v, want 10 true", ts, ok)
	}
	if err := s.ApplyOpsAt(20, []Op{{Key: key, Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if ts, ok := latest(); !ok || ts != 20 {
		t.Fatalf("after delete: ts=%d found=%v, want 20 true", ts, ok)
	}
	// A key never written is not found.
	if err := s.ViewAt(0, func(x *Txn) error {
		_, ok, err := x.LatestVersion(VertexPropKey(1, 8, 1))
		if ok {
			t.Error("never-written key reported found")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLatestVersionNeedsAManagedStore(t *testing.T) {
	s := openM5(t, false)
	err := s.ViewAt(0, func(x *Txn) error {
		_, _, err := x.LatestVersion(VertexPropKey(1, 7, 1))
		return err
	})
	if !errors.Is(err, ErrUnmanaged) {
		t.Fatalf("got %v, want ErrUnmanaged", err)
	}
}

func TestDeleteVertexDropsLabelsPropsAndCardinality(t *testing.T) {
	s := openM5(t, false)
	if err := s.Update(func(x *Txn) error {
		if err := x.CreateVertex(1, 5, []uint16{1, 2}); err != nil {
			return err
		}
		if err := x.CreateVertex(1, 6, []uint16{1}); err != nil {
			return err
		}
		if err := x.Set(VertexPropKey(1, 5, 3), []byte("a")); err != nil {
			return err
		}
		return x.Set(VertexPropKey(1, 6, 3), []byte("b"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *Txn) error { return x.DeleteVertex(1, 5) }); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		if ok, _ := x.VertexExists(1, 5); ok {
			t.Error("stub survived")
		}
		for _, l := range []uint16{1, 2} {
			if _, err := x.Get(LabelIndexKey(1, l, 5)); !errors.Is(err, ErrNotFound) {
				t.Errorf("label %d row survived: %v", l, err)
			}
		}
		if _, err := x.Get(VertexPropKey(1, 5, 3)); !errors.Is(err, ErrNotFound) {
			t.Errorf("prop survived: %v", err)
		}
		if n, _ := x.LabelCardinality(1, 1); n != 1 {
			t.Errorf("cardinality(1)=%d, want 1", n)
		}
		if n, _ := x.LabelCardinality(1, 2); n != 0 {
			t.Errorf("cardinality(2)=%d, want 0", n)
		}
		// The neighbour is untouched.
		if ok, _ := x.VertexExists(1, 6); !ok {
			t.Error("other vertex lost its stub")
		}
		if _, err := x.Get(VertexPropKey(1, 6, 3)); err != nil {
			t.Errorf("other vertex lost its prop: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLabelEditsAreIdempotent(t *testing.T) {
	s := openM5(t, false)
	card := func() uint64 {
		var n uint64
		_ = s.ViewAt(0, func(x *Txn) (err error) { n, err = x.LabelCardinality(1, 4); return })
		return n
	}
	do := func(f func(x *Txn) error) {
		t.Helper()
		if err := s.Update(f); err != nil {
			t.Fatal(err)
		}
	}
	do(func(x *Txn) error { return x.CreateVertex(1, 9, nil) })
	do(func(x *Txn) error { return x.AddLabel(1, 9, 4) })
	do(func(x *Txn) error { return x.AddLabel(1, 9, 4) })
	if n := card(); n != 1 {
		t.Fatalf("after double add: %d, want 1", n)
	}
	do(func(x *Txn) error { return x.RemoveLabel(1, 9, 4) })
	do(func(x *Txn) error { return x.RemoveLabel(1, 9, 4) })
	if n := card(); n != 0 {
		t.Fatalf("after double remove: %d, want 0", n)
	}
	// Removing a label never added must not underflow.
	do(func(x *Txn) error { return x.RemoveLabel(1, 9, 11) })
}

func TestDeleteEdgeHalvesMirrorSetEdge(t *testing.T) {
	s := openM5(t, false)
	count := func() uint64 {
		var n uint64
		_ = s.ViewAt(0, func(x *Txn) (err error) { n, err = x.EdgeTypeCount(1, 3); return })
		return n
	}
	if err := s.Update(func(x *Txn) error { return x.SetEdgeLocal(1, 1, 3, 2, 0, []byte("p")) }); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 1 {
		t.Fatalf("after set: %d, want 1", n)
	}
	del := func() {
		if err := s.Update(func(x *Txn) error {
			if err := x.DeleteEdgeOut(1, 1, 3, 2, 0); err != nil {
				return err
			}
			return x.DeleteEdgeIn(1, 2, 3, 1, 0)
		}); err != nil {
			t.Fatal(err)
		}
	}
	del()
	del() // replay must not under-count
	if n := count(); n != 0 {
		t.Fatalf("after delete: %d, want 0", n)
	}
	_ = s.ViewAt(0, func(x *Txn) error {
		if _, err := x.Get(AdjOutKey(1, 1, 3, 2, 0)); !errors.Is(err, ErrNotFound) {
			t.Errorf("out row survived: %v", err)
		}
		if _, err := x.Get(AdjInKey(1, 2, 3, 1, 0)); !errors.Is(err, ErrNotFound) {
			t.Errorf("in row survived: %v", err)
		}
		return nil
	})
}

func TestVertexEdgesListsBothDirections(t *testing.T) {
	s := openM5(t, false)
	if err := s.Update(func(x *Txn) error {
		if err := x.SetEdgeLocal(1, 1, 3, 2, 0, nil); err != nil { // 1 -> 2
			return err
		}
		if err := x.SetEdgeLocal(1, 1, 4, 3, 7, nil); err != nil { // 1 -> 3
			return err
		}
		return x.SetEdgeLocal(1, 9, 3, 1, 5, nil) // 9 -> 1
	}); err != nil {
		t.Fatal(err)
	}
	type e struct {
		out        bool
		etype      uint16
		other, seq uint64
	}
	var got []e
	if err := s.Update(func(x *Txn) error {
		return x.VertexEdges(1, 1, func(out bool, et uint16, o, sq uint64) error {
			got = append(got, e{out, et, o, sq})
			// fn may delete what it is handed.
			if out {
				return x.DeleteEdgeOut(1, 1, et, o, sq)
			}
			return x.DeleteEdgeIn(1, 1, et, o, sq)
		})
	}); err != nil {
		t.Fatal(err)
	}
	want := []e{{true, 3, 2, 0}, {true, 4, 3, 7}, {false, 3, 9, 5}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

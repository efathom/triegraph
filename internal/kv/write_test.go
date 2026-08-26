package kv

import (
	"encoding/binary"
	"sort"
	"testing"
)

func TestNextVertexIDMonotonic(t *testing.T) {
	st, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	if err := st.Update(func(x *Txn) error {
		for i := uint64(1); i <= 100; i++ {
			got, err := x.NextVertexID(7)
			if err != nil {
				return err
			}
			if got != i {
				t.Fatalf("NextVertexID=%d want %d", got, i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Counter persists across transactions.
	if err := st.ViewAt(0, func(x *Txn) error {
		v, err := x.Get(NextVertexIDKey(7))
		if err != nil {
			return err
		}
		if got := binary.BigEndian.Uint64(v); got != 100 {
			t.Fatalf("persisted NextVertexID=%d want 100", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCreateVertexAndFirstLabelVertex(t *testing.T) {
	st, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	const pid = 3
	if err := st.Update(func(x *Txn) error {
		if err := x.CreateVertex(pid, 5, []uint16{1, 2}); err != nil {
			return err
		}
		if err := x.CreateVertex(pid, 9, []uint16{1}); err != nil {
			return err
		}
		// Idempotent re-create of an existing vid.
		if err := x.CreateVertex(pid, 5, []uint16{1, 2}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := st.ViewAt(0, func(x *Txn) error {
		if got, err := x.VertexExists(pid, 5); err != nil || !got {
			t.Fatalf("VertexExists(5)=%v,%v want true,nil", got, err)
		}
		if got, err := x.VertexExists(pid, 999); err != nil || got {
			t.Fatalf("VertexExists(999)=%v,%v want false,nil", got, err)
		}

		// FirstLabelVertex returns the lowest vid carrying all labels.
		got, found, err := x.FirstLabelVertex(pid, []uint16{1, 2})
		if err != nil || !found || got != 5 {
			t.Fatalf("FirstLabelVertex(1,2)=%d,%v,%v want 5,true,nil", got, found, err)
		}
		got, found, err = x.FirstLabelVertex(pid, []uint16{1})
		if err != nil || !found || got != 5 {
			t.Fatalf("FirstLabelVertex(1)=%d,%v,%v want 5,true,nil", got, found, err)
		}
		if got, found, err = x.FirstLabelVertex(pid, []uint16{2, 1}); err != nil || !found || got != 5 {
			t.Fatalf("FirstLabelVertex(2,1)=%d,%v,%v want 5,true,nil", got, found, err)
		}
		if _, found, err := x.FirstLabelVertex(pid, []uint16{3}); err != nil || found {
			t.Fatalf("FirstLabelVertex(3)=found %v,err %v want false,nil", found, err)
		}
		if _, found, err := x.FirstLabelVertex(pid, nil); err != nil || found {
			t.Fatalf("FirstLabelVertex(nil)=found %v,err %v want false,nil", found, err)
		}

		l1, err := x.LabelVertices(pid, 1)
		if err != nil {
			return err
		}
		sort.Slice(l1, func(a, b int) bool { return l1[a] < l1[b] })
		if len(l1) != 2 || l1[0] != 5 || l1[1] != 9 {
			t.Fatalf("LabelVertices(1)=%v want [5 9]", l1)
		}
		l2, err := x.LabelVertices(pid, 2)
		if err != nil {
			return err
		}
		if len(l2) != 1 || l2[0] != 5 {
			t.Fatalf("LabelVertices(2)=%v want [5]", l2)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

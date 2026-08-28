package kv

import (
	"encoding/binary"
	"errors"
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

// openTestStore opens an in-memory store, in the shape the existing tests
// in this file use inline.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// A vid must land inside its partition's own range. Route(vid) names a
// partition by range, so a vid outside its range is a row nothing can find
// — written to one partition and read from another, with no error.
func TestNextVertexIDInStaysInsideTheRange(t *testing.T) {
	s := openTestStore(t)
	r := VIDRange{Lo: 1000, Hi: 2000}

	var got []uint64
	for i := 0; i < 3; i++ {
		if err := s.Update(func(x *Txn) error {
			v, err := x.NextVertexIDIn(7, r)
			got = append(got, v)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range got {
		if !r.Contains(v) {
			t.Errorf("allocated vid %d outside range [%d,%d)", v, r.Lo, r.Hi)
		}
	}
	// Strictly increasing, so two vertices never collide.
	for i := 1; i < len(got); i++ {
		if got[i] <= got[i-1] {
			t.Errorf("allocations %v are not strictly increasing", got)
		}
	}
}

// Two partitions must not hand out the same id, even though both counters
// start at zero — that is the whole failure being fixed.
func TestNextVertexIDInSeparatesPartitions(t *testing.T) {
	s := openTestStore(t)
	lo := VIDRange{Lo: 0, Hi: 1000}
	hi := VIDRange{Lo: 1000, Hi: 2000}

	var a, b uint64
	if err := s.Update(func(x *Txn) error {
		var err error
		if a, err = x.NextVertexIDIn(1, lo); err != nil {
			return err
		}
		b, err = x.NextVertexIDIn(2, hi)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatalf("partitions 1 and 2 both allocated vid %d", a)
	}
	if !lo.Contains(a) || !hi.Contains(b) {
		t.Errorf("vids %d and %d are not in their own ranges", a, b)
	}
}

// A full partition is an ERROR. Wrapping past Hi would allocate an id the
// next partition owns, and the two would then disagree about who holds it.
func TestNextVertexIDInRefusesToLeaveTheRange(t *testing.T) {
	s := openTestStore(t)
	r := VIDRange{Lo: 10, Hi: 12} // room for exactly two

	if err := s.Update(func(x *Txn) error {
		for i := 0; i < 2; i++ {
			if _, err := x.NextVertexIDIn(3, r); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	err := s.Update(func(x *Txn) error {
		_, e := x.NextVertexIDIn(3, r)
		return e
	})
	if err == nil {
		t.Fatal("a third allocation from a two-vertex range succeeded; " +
			"it would collide with the next partition")
	}
	if !errors.Is(err, ErrRangeExhausted) {
		t.Errorf("got %v, want ErrRangeExhausted", err)
	}
}

// A split narrows a range. The counter keeps counting where it was, and
// only fails once it has actually passed the new bound.
func TestNextVertexIDInSurvivesANarrowedRange(t *testing.T) {
	s := openTestStore(t)
	wide := VIDRange{Lo: 0, Hi: 100}

	if err := s.Update(func(x *Txn) error {
		for i := 0; i < 5; i++ {
			if _, err := x.NextVertexIDIn(4, wide); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// A split at 50 leaves this partition [0,50): still room.
	narrowed := VIDRange{Lo: 0, Hi: 50}
	var v uint64
	if err := s.Update(func(x *Txn) error {
		var e error
		v, e = x.NextVertexIDIn(4, narrowed)
		return e
	}); err != nil {
		t.Fatalf("a narrowed range that still has room refused: %v", err)
	}
	if !narrowed.Contains(v) {
		t.Errorf("vid %d is outside the narrowed range", v)
	}

	// A split at 3 leaves it full: the counter is already past.
	if err := s.Update(func(x *Txn) error {
		_, e := x.NextVertexIDIn(4, VIDRange{Lo: 0, Hi: 3})
		return e
	}); !errors.Is(err, ErrRangeExhausted) {
		t.Errorf("a range narrower than the counter gave %v, want ErrRangeExhausted", err)
	}
}

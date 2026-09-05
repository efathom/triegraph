package index

import (
	"testing"

	"triegraph/internal/arena"
)

// B7: adjacency keys are src|etype|dst|seq, so parallel edges to the same
// dst are distinct keys with the same cursor Key(). Leapfrog Triejoin needs
// each trie level to be a set — with duplicates it re-yields the matched
// key once per repetition.
func TestCursorKeysAreStrictlyIncreasing(t *testing.T) {
	a, err := arena.New("t", 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	// b -> 1 twice (seq 0 and 1), b -> 2 once.
	run, err := BuildAdjRun(a, []uint64{1, 1, 2}, []uint64{0, 1, 0})
	if err != nil {
		t.Fatal(err)
	}
	var got []uint64
	for c := run.Cursor(); !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	want := []uint64{1, 2}
	if len(got) != len(want) {
		t.Fatalf("cursor yielded %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("cursor yielded %v, want %v", got, want)
		}
	}
}

// B7 (cont.): the duplicate must not survive into the join result.
func TestIntersectYieldsEachKeyOnce(t *testing.T) {
	a, err := arena.New("t", 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	r1, err := BuildAdjRun(a, []uint64{1, 1, 2, 3, 3, 3}, []uint64{0, 1, 0, 0, 1, 2})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := BuildAdjRun(a, []uint64{1, 2, 3, 3}, []uint64{0, 0, 0, 1})
	if err != nil {
		t.Fatal(err)
	}
	got := Collect([]Cursor{r1.Cursor(), r2.Cursor()})
	want := []uint64{1, 2, 3}
	if len(got) != len(want) {
		t.Fatalf("intersection = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("intersection = %v, want %v", got, want)
		}
	}
}

// A Seek that lands on a run of duplicates must expose the run once.
func TestSeekOntoDuplicateRun(t *testing.T) {
	c := NewSliceCursor([]uint64{1, 5, 5, 5, 9})
	c.Seek(5)
	if c.AtEnd() || c.Key() != 5 {
		t.Fatalf("after Seek(5): AtEnd=%v Key=%d", c.AtEnd(), c.Key())
	}
	if !c.Next() {
		t.Fatal("Next() after the duplicate run reported exhausted")
	}
	if c.Key() != 9 {
		t.Errorf("Key after Next = %d, want 9 (the run should advance past all 5s)", c.Key())
	}
}

// D5: Intersect sorted the caller's slice in place, so a caller that keeps
// the slice to close its cursors afterwards got them in a different order.
func TestIntersectDoesNotReorderCallerSlice(t *testing.T) {
	c1 := NewSliceCursor([]uint64{5, 6})
	c2 := NewSliceCursor([]uint64{1, 5})
	c3 := NewSliceCursor([]uint64{3, 5})
	cs := []Cursor{c1, c2, c3}
	Collect(cs)
	if cs[0] != Cursor(c1) || cs[1] != Cursor(c2) || cs[2] != Cursor(c3) {
		t.Error("Intersect reordered the caller's slice in place")
	}
}

// C1: the LTJ cursor contract must include release. The production cursor
// (kv.AdjCursor) owns a Badger iterator and a read transaction; without
// Close on the interface an operator holding a Cursor cannot release them.
func TestCursorInterfaceRequiresClose(t *testing.T) {
	var _ interface {
		Next() bool
		Seek(uint64)
		Key() uint64
		AtEnd() bool
		Close()
	} = Cursor(NewSliceCursor(nil))
}

// Merge2 must close both of its tiers.
func TestMerge2ClosesBothTiers(t *testing.T) {
	a := &closeCounter{Cursor: NewSliceCursor([]uint64{1})}
	b := &closeCounter{Cursor: NewSliceCursor([]uint64{2})}
	NewMerge2(a, b).Close()
	if a.closed != 1 || b.closed != 1 {
		t.Errorf("closes = %d/%d, want 1/1", a.closed, b.closed)
	}
}

type closeCounter struct {
	Cursor
	closed int
}

func (c *closeCounter) Close() { c.closed++ }

// D11: an empty AdjRun is a valid run — Dsts/Seqs report empty, and its
// cursor is immediately exhausted.
func TestEmptyAdjRun(t *testing.T) {
	a, err := arena.New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	r, err := BuildAdjRun(a, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.Len() != 0 {
		t.Errorf("Len = %d, want 0", r.Len())
	}
	if len(r.Dsts()) != 0 || len(r.Seqs()) != 0 {
		t.Errorf("Dsts = %v Seqs = %v, want both empty", r.Dsts(), r.Seqs())
	}
	c := r.Cursor()
	defer c.Close()
	if !c.AtEnd() {
		t.Error("cursor over an empty run is not AtEnd")
	}
}

// D11: DrawUniform is documented as returning draws from the run; it
// returns dst values, and an empty run yields none.
func TestDrawUniformOnEmptyRun(t *testing.T) {
	a, err := arena.New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	r, err := BuildAdjRun(a, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.DrawUniform(5, fixedRNG{}); len(got) != 0 {
		t.Errorf("DrawUniform on an empty run = %v, want none", got)
	}
}

type fixedRNG struct{}

func (fixedRNG) Intn(n int) int { return 0 }

// A run past maxAdjRunEdges would overflow the 8+n*16 alloc size and wrap
// the uint32(n*8) seqs offset, aliasing the two columns. The guard is tested
// through the size helper: building a real 4 GiB run in a test is out of
// the question, and the helper is the exact check BuildAdjRun runs first.
func TestBuildAdjRunRejectsOversizeRun(t *testing.T) {
	if _, err := adjRunAllocSize(maxAdjRunEdges + 1); err == nil {
		t.Fatalf("size for %d edges returned nil, want an overflow error", maxAdjRunEdges+1)
	}
	if size, err := adjRunAllocSize(3); err != nil || size != 8+3*16 {
		t.Fatalf("size for 3 edges = %d, %v; want 56, nil", size, err)
	}
	a, err := arena.New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	if _, err := BuildAdjRun(a, []uint64{1}, nil); err == nil {
		t.Fatal("BuildAdjRun with mismatched lengths returned nil, want an error")
	}
}

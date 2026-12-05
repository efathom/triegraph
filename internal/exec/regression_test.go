package exec

import (
	"errors"
	"testing"

	"triegraph/internal/index"
)

// countingCursor records that it was released, so the operator tests can
// assert the cursor lifecycle rather than the operator's internals.
type countingCursor struct {
	index.Cursor
	src    *countingSource
	closed bool
}

func (c *countingCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.src.closed++
}

type countingSource struct {
	adj    map[uint64][]uint64
	in     map[uint64][]uint64
	opened int
	closed int
}

func (s *countingSource) wrap(keys []uint64) index.Cursor {
	s.opened++
	return &countingCursor{Cursor: index.NewSliceCursor(keys), src: s}
}

func (s *countingSource) Out(vid uint64) index.Cursor { return s.wrap(s.adj[vid]) }
func (s *countingSource) In(vid uint64) index.Cursor  { return s.wrap(s.in[vid]) }

func drain(op Operator) int {
	n := 0
	for op.Next() {
		n++
	}
	return n
}

// C1: index.Cursor had no Close, so Expand dropped every cursor it opened.
// With the production CursorSource each of those is a Badger iterator and a
// pinned read transaction.
func TestExpandReleasesEveryCursor(t *testing.T) {
	src := &countingSource{adj: map[uint64][]uint64{1: {10, 11}, 2: {20}, 3: nil}}
	e := NewExpand(NewVertexScan("a", []uint64{1, 2, 3}), src, "a", "b")
	if got := drain(e); got != 3 {
		t.Fatalf("rows = %d, want 3", got)
	}
	e.Close()
	if src.opened == 0 {
		t.Fatal("no cursors were opened; the test proves nothing")
	}
	if src.closed != src.opened {
		t.Errorf("closed %d of %d cursors", src.closed, src.opened)
	}
}

// C1: a consumer that stops early (LIMIT) must still release the cursor the
// pipeline is holding when Close arrives.
func TestExpandReleasesCursorOnEarlyClose(t *testing.T) {
	src := &countingSource{adj: map[uint64][]uint64{1: {10, 11, 12, 13}}}
	e := NewExpand(NewVertexScan("a", []uint64{1}), src, "a", "b")
	lim := NewLimit(e, 0, 1)
	if !lim.Next() {
		t.Fatal("no rows")
	}
	lim.Close()
	if src.closed != src.opened || src.opened == 0 {
		t.Errorf("closed %d of %d cursors after an early Close", src.closed, src.opened)
	}
}

// C1: LTJBind opens two cursors per child row and dropped both after
// collecting the intersection.
func TestLTJBindReleasesBothCursors(t *testing.T) {
	src := &countingSource{
		adj: map[uint64][]uint64{2: {3, 4, 5}},
		in:  map[uint64][]uint64{1: {4, 5, 6}},
	}
	child := NewVertexScan("b", []uint64{2})
	rows := []Row{{"a": VID(1), "b": VID(2)}}
	l := NewLTJBind(&fixedRows{rows: rows}, src, "b", "a", "c")
	_ = child
	if got := drain(l); got != 2 {
		t.Fatalf("rows = %d, want 2 (dst 4 and 5)", got)
	}
	l.Close()
	if src.opened != 2 {
		t.Fatalf("opened %d cursors, want 2", src.opened)
	}
	if src.closed != 2 {
		t.Errorf("closed %d of 2 cursors", src.closed)
	}
}

// fixedRows is a source of pre-built rows.
type fixedRows struct {
	rows []Row
	pos  int
	row  Row
	err  error
}

func (f *fixedRows) Next() bool {
	if f.pos >= len(f.rows) {
		return false
	}
	f.row = f.rows[f.pos]
	f.pos++
	return true
}
func (f *fixedRows) Row() Row   { return f.row }
func (f *fixedRows) Close()     {}
func (f *fixedRows) Err() error { return f.err }

// C2: an operator that fails mid-stream returned false, which is
// indistinguishable from exhaustion. Sort/Aggregate/HashJoin all
// materialize with `for child.Next()`, so the caller got a successfully
// returned, silently truncated result set.
var errWrite = errors.New("write failed")

// failingWrite is a TxWriter whose second vertex creation fails.
type failingWrite struct {
	TxWriter
	calls int
}

func (w *failingWrite) CreateVertex([]uint16, map[uint16]Value) (uint64, error) {
	w.calls++
	if w.calls > 1 {
		return 0, errWrite
	}
	return 7, nil
}

// failingMerge is a MERGE over a graph with nothing to match, so every
// row creates, and the second creation fails.
func failingMerge() *Merge {
	g := newMergeGraph()
	return NewMerge(NewVertexScan("x", []uint64{1, 2, 3}), &failingWrite{}, g.reads(),
		MergePattern{Nodes: []MergeNode{{Var: "n", Labels: []uint16{5}}}}, nil, nil)
}

func TestMergeErrorSurfacesThroughOperator(t *testing.T) {
	m := failingMerge()
	drain(m)
	var op Operator = m
	if op.Err() == nil {
		t.Fatal("Err() through the Operator interface = nil, want the write error")
	}
	if !errors.Is(op.Err(), errWrite) {
		t.Errorf("Err() = %v, want errWrite", op.Err())
	}
}

// C2: every operator forwards its child's error, so a failure deep in the
// pipeline is visible at the root rather than looking like end-of-input.
func TestErrorPropagatesThroughPipeline(t *testing.T) {
	build := func() Operator {
		return failingMerge()
	}
	for name, op := range map[string]Operator{
		"Produce":   NewProduce(build(), []string{"n"}),
		"Sort":      NewSort(build(), []string{"n"}, []bool{false}),
		"Limit":     NewLimit(build(), 0, 100),
		"Filter":    NewFilter(build(), func(Row) bool { return true }),
		"Aggregate": NewAggregate(build(), []string{"n"}, nil),
		"HashJoin":  NewHashJoin(build(), NewVertexScan("y", []uint64{1}), "n", "y"),
	} {
		drain(op)
		if op.Err() == nil {
			t.Errorf("%s: Err() = nil, want the child's error", name)
		}
	}
}

// A pipeline that completes normally reports no error.
func TestNoErrorOnCleanRun(t *testing.T) {
	op := NewProduce(NewVertexScan("a", []uint64{1, 2}), []string{"a"})
	if got := drain(op); got != 2 {
		t.Fatalf("rows = %d, want 2", got)
	}
	if op.Err() != nil {
		t.Errorf("Err() = %v, want nil", op.Err())
	}
}

// D8: Sort indexed desc[i] for every key without checking the lengths
// match, so a planner bug presented as a panic inside sort.SliceStable.
func TestSortToleratesShortDescSlice(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked on a short desc slice: %v", r)
		}
	}()
	child := &fixedRows{rows: []Row{{"a": VID(3), "b": VID(1)}, {"a": VID(1), "b": VID(2)}, {"a": VID(2), "b": VID(3)}}}
	s := NewSort(child, []string{"a", "b"}, []bool{true}) // desc is one short
	var got []uint64
	for s.Next() {
		got = append(got, vidOf(s.Row()["a"]))
	}
	want := []uint64{3, 2, 1}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v (missing desc entries default to ascending)", got, want)
		}
	}
}

func TestSortToleratesLongDescSlice(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked on a long desc slice: %v", r)
		}
	}()
	child := &fixedRows{rows: []Row{{"a": VID(3)}, {"a": VID(1)}, {"a": VID(2)}}}
	s := NewSort(child, []string{"a"}, []bool{false, true, true})
	drain(s)
}

// A cursor that failed is also exhausted, so an operator that only looks at
// AtEnd reports "this vertex has no neighbours" and the query returns a
// short result set with a nil Err — a silent wrong answer, not a failure.
func TestExpandSurfacesCursorErrors(t *testing.T) {
	boom := errors.New("badger exploded")
	src := &failingSource{err: boom}
	e := NewExpand(NewVertexScan("a", []uint64{1, 2}), src, "a", "b")
	defer e.Close()
	if e.Next() {
		t.Fatal("Expand yielded a row over a failed cursor")
	}
	if !errors.Is(e.Err(), boom) {
		t.Errorf("Err = %v, want the cursor's failure", e.Err())
	}
}

func TestLTJBindNSurfacesCursorErrors(t *testing.T) {
	boom := errors.New("badger exploded")
	src := &failingSource{err: boom}
	child := NewVertexScan("a", []uint64{1})
	l := NewLTJBindN(child, src, []LTJLeg{{Var: "a", Dir: LTJOut}, {Var: "a", Dir: LTJIn}}, "b")
	defer l.Close()
	if l.Next() {
		t.Fatal("LTJBindN yielded a row over a failed cursor")
	}
	if !errors.Is(l.Err(), boom) {
		t.Errorf("Err = %v, want the cursor's failure", l.Err())
	}
}

type failingSource struct{ err error }

func (s *failingSource) Out(uint64) index.Cursor { return index.NewErrCursor(s.err) }
func (s *failingSource) In(uint64) index.Cursor  { return index.NewErrCursor(s.err) }

// An undirected relationship is the union of both adjacencies. Running it
// as an out-edge returns a fraction of the matches.
func TestExpandBothUnionsAdjacency(t *testing.T) {
	src := &countingSource{
		adj: map[uint64][]uint64{1: {10, 20}},
		in:  map[uint64][]uint64{1: {20, 30}},
	}
	e := NewExpandBoth(NewVertexScan("a", []uint64{1}), src, "a", "b")
	defer e.Close()
	var got []uint64
	for e.Next() {
		v, _ := e.Row()["b"].AsVID()
		got = append(got, v)
	}
	if len(got) != 3 || got[0] != 10 || got[1] != 20 || got[2] != 30 {
		t.Errorf("undirected expand = %v, want [10 20 30] deduped and in order", got)
	}
}

// Product is what keeps a disconnected pattern in the plan. Without it the
// planner has to drop a component, and its variables come back unbound.
func TestProductIsACrossProduct(t *testing.T) {
	left := NewVertexScan("a", []uint64{1, 2})
	right := NewVertexScan("b", []uint64{10, 20, 30})
	p := NewProduct(left, right)
	defer p.Close()
	n := 0
	for p.Next() {
		r := p.Row()
		if _, ok := r["a"].AsVID(); !ok {
			t.Fatalf("row %v lost its left binding", r)
		}
		if _, ok := r["b"].AsVID(); !ok {
			t.Fatalf("row %v lost its right binding", r)
		}
		n++
	}
	if n != 6 {
		t.Errorf("product emitted %d rows, want 6", n)
	}
}

// An empty right side means an empty product, not the left side alone.
func TestProductWithEmptyRightYieldsNothing(t *testing.T) {
	p := NewProduct(NewVertexScan("a", []uint64{1, 2}), NewVertexScan("b", nil))
	defer p.Close()
	if p.Next() {
		t.Error("product with an empty right side emitted a row")
	}
}

// Cypher's empty-input answers differ per aggregate: count is 0, sum is 0,
// min/max/avg are null. Reading the accumulator straight out returns the
// zero Value instead.
func TestAggregateEmptyGroupEmitsCypherDefaults(t *testing.T) {
	src := newRowSource([]Row{{"g": Str("k")}}) // "x" is never bound
	a := NewAggregate(src, []string{"g"}, []Agg{
		{Func: AggMin, Var: "x", Out: "mn"},
		{Func: AggMax, Var: "x", Out: "mx"},
		{Func: AggSum, Var: "x", Out: "sm"},
		{Func: AggAvg, Var: "x", Out: "av"},
		{Func: AggCount, Out: "n"},
	})
	defer a.Close()
	if !a.Next() {
		t.Fatal("no group emitted")
	}
	r := a.Row()
	for _, c := range []string{"mn", "mx", "av"} {
		if !r[c].IsNull() {
			t.Errorf("%s = %v, want null", c, r[c])
		}
	}
	if v, ok := r["sm"].AsInt(); !ok || v != 0 {
		t.Errorf("sum = %v, want Int(0)", r["sm"])
	}
	if v, ok := r["n"].AsInt(); !ok || v != 1 {
		t.Errorf("count = %v, want Int(1)", r["n"])
	}
}

// An explicit null is the same as an absent binding everywhere else in the
// engine, so aggregates must skip both.
func TestAggregateSkipsExplicitNulls(t *testing.T) {
	src := newRowSource([]Row{
		{"g": Str("k"), "x": Int(5)},
		{"g": Str("k"), "x": Null()},
	})
	a := NewAggregate(src, []string{"g"}, []Agg{{Func: AggCountVar, Var: "x", Out: "n"}})
	defer a.Close()
	if !a.Next() {
		t.Fatal("no group emitted")
	}
	if v, _ := a.Row()["n"].AsInt(); v != 1 {
		t.Errorf("count(x) = %v, want 1 (the null does not count)", a.Row()["n"])
	}
}

func TestUnwindExpandsAList(t *testing.T) {
	u := NewUnwind(NewSingleRow(), "x", func(Row) ([]Value, error) {
		return []Value{Int(1), Int(2), Int(3)}, nil
	})
	defer u.Close()
	var got []int64
	for u.Next() {
		v, _ := u.Row()["x"].AsInt()
		got = append(got, v)
	}
	if len(got) != 3 {
		t.Errorf("UNWIND emitted %v, want three rows", got)
	}
}

package exec

import (
	"errors"
	"sort"
	"testing"

	"triegraph/internal/index"
)

// typedMemSource is an in-memory TypedCursorSource: adjacency keyed by
// (vertex, edge type). The untyped Out/In merge every type, the way the
// production union source does.
type typedMemSource struct {
	out map[uint64]map[uint16][]uint64
	in  map[uint64]map[uint16][]uint64
}

func mergeTypes(m map[uint16][]uint64, types []uint16) []uint64 {
	var all []uint64
	if len(types) == 0 {
		for _, vs := range m {
			all = append(all, vs...)
		}
	} else {
		for _, t := range types {
			all = append(all, m[t]...)
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	out := all[:0]
	for i, v := range all {
		if i == 0 || v != all[i-1] {
			out = append(out, v)
		}
	}
	return out
}

func (s *typedMemSource) Out(vid uint64) index.Cursor {
	return index.NewSliceCursor(mergeTypes(s.out[vid], nil))
}
func (s *typedMemSource) In(vid uint64) index.Cursor {
	return index.NewSliceCursor(mergeTypes(s.in[vid], nil))
}
func (s *typedMemSource) OutTyped(vid uint64, types []uint16) index.Cursor {
	return index.NewSliceCursor(mergeTypes(s.out[vid], types))
}
func (s *typedMemSource) InTyped(vid uint64, types []uint16) index.Cursor {
	return index.NewSliceCursor(mergeTypes(s.in[vid], types))
}

func collectVIDs(t *testing.T, op Operator, col string) []uint64 {
	t.Helper()
	defer op.Close()
	var out []uint64
	for op.Next() {
		v, ok := op.Row()[col].AsVID()
		if !ok {
			t.Fatalf("column %q is not a vertex binding in %v", col, op.Row())
		}
		out = append(out, v)
	}
	if err := op.Err(); err != nil {
		t.Fatalf("operator error: %v", err)
	}
	return out
}

// An expansion over [:A] must not see [:B] neighbours, even when the source
// underneath carries both (the plan-wide union). Before per-leg filtering,
// both queries below returned both neighbours.
func TestExpandAppliesEdgeTypeFilter(t *testing.T) {
	const A, B = uint16(2), uint16(3)
	src := &typedMemSource{out: map[uint64]map[uint16][]uint64{
		1: {A: {10}, B: {11}},
	}}

	gotA := collectVIDs(t, NewExpandTyped(NewVertexScan("a", []uint64{1}), src, "a", "b", []uint16{A}), "b")
	if len(gotA) != 1 || gotA[0] != 10 {
		t.Fatalf("[:A] expand = %v, want [10]", gotA)
	}

	gotB := collectVIDs(t, NewExpandTyped(NewVertexScan("a", []uint64{1}), src, "a", "b", []uint16{B}), "b")
	if len(gotB) != 1 || gotB[0] != 11 {
		t.Fatalf("[:B] expand = %v, want [11]", gotB)
	}

	// Directed variants filter too.
	src.in = map[uint64]map[uint16][]uint64{1: {A: {20}, B: {21}}}
	gotIn := collectVIDs(t, NewExpandInTyped(NewVertexScan("a", []uint64{1}), src, "a", "b", []uint16{B}), "b")
	if len(gotIn) != 1 || gotIn[0] != 21 {
		t.Fatalf("[:B] in-expand = %v, want [21]", gotIn)
	}
}

// A typed leg over a source that cannot filter must fail loudly, not scan
// the union and call it the answer.
func TestExpandTypedNeedsTypedSource(t *testing.T) {
	src := &countingSource{adj: map[uint64][]uint64{1: {10, 11}}}
	e := NewExpandTyped(NewVertexScan("a", []uint64{1}), src, "a", "b", []uint16{2})
	defer e.Close()
	if e.Next() {
		t.Fatal("typed expand over an untyped source yielded a row")
	}
	if e.Err() == nil {
		t.Fatal("typed expand over an untyped source reported no error")
	}
}

// Each LTJ leg intersects only its own types: with x -[:A]-> {10,11} and
// y -[:B]-> {10,11} the shared [:B] neighbour 11 must not survive.
func TestLTJLegAppliesEdgeTypeFilter(t *testing.T) {
	const A, B = uint16(2), uint16(3)
	src := &typedMemSource{out: map[uint64]map[uint16][]uint64{
		1: {A: {10}, B: {10, 11}},
		2: {A: {11}, B: {10}},
	}}
	child := &fixedRows{rows: []Row{{"x": VID(1), "y": VID(2)}}}
	legs := []LTJLeg{{Var: "x", Dir: LTJOut, Types: []uint16{A}}, {Var: "y", Dir: LTJOut, Types: []uint16{B}}}
	got := collectVIDs(t, NewLTJBindN(child, src, legs, "z"), "z")
	if len(got) != 1 || got[0] != 10 {
		t.Fatalf("typed intersection = %v, want [10]", got)
	}
}

// The production source restricts per call: OutTyped(1, [7]) sees only
// type-7 edges while the union cursor sees both.
func TestKVCursorSourceOutTypedRestrictsTypes(t *testing.T) {
	s := loadGraph(t, [][3]uint64{{1, 5, 7}, {1, 3, 8}})
	src := NewKVCursorSource(s, 0, 1, []uint16{7, 8})
	defer src.Close()

	keys := func(c index.Cursor) []uint64 {
		defer c.Close()
		var out []uint64
		for ; !c.AtEnd(); c.Next() {
			out = append(out, c.Key())
		}
		if err := c.Err(); err != nil {
			t.Fatalf("cursor error: %v", err)
		}
		return out
	}
	if got := keys(src.OutTyped(1, []uint16{7})); len(got) != 1 || got[0] != 5 {
		t.Fatalf("OutTyped(1, [7]) = %v, want [5]", got)
	}
	if got := keys(src.OutTyped(1, []uint16{8})); len(got) != 1 || got[0] != 3 {
		t.Fatalf("OutTyped(1, [8]) = %v, want [3]", got)
	}
	if got := keys(src.Out(1)); len(got) != 2 {
		t.Fatalf("Out(1) = %v, want both neighbours", got)
	}
	// Empty types means the source's own set — the same cursor Out returns.
	if got := keys(src.OutTyped(1, nil)); len(got) != 2 {
		t.Fatalf("OutTyped(1, nil) = %v, want both neighbours", got)
	}
}

// An Aggregate whose child fails mid-stream must surface the failure and
// emit nothing — not the partial groups gathered before the failure.
func TestAggregateSurfacesChildError(t *testing.T) {
	boom := errors.New("child exploded")
	a := NewAggregate(&fixedRows{rows: []Row{{"g": VID(1)}, {"g": VID(1)}}, err: boom},
		[]string{"g"}, []Agg{{Func: AggCount, Out: "c"}})
	defer a.Close()
	if n := drain(a); n != 0 {
		t.Fatalf("aggregate over a failed child emitted %d rows, want 0", n)
	}
	if !errors.Is(a.Err(), boom) {
		t.Fatalf("aggregate Err() = %v, want the child's failure", a.Err())
	}
}

// Same for Sort: a failed drain is an error, not a short sorted prefix.
func TestSortSurfacesChildError(t *testing.T) {
	boom := errors.New("child exploded")
	s := NewSort(&fixedRows{rows: []Row{{"a": VID(2)}, {"a": VID(1)}}, err: boom},
		[]string{"a"}, []bool{false})
	defer s.Close()
	if n := drain(s); n != 0 {
		t.Fatalf("sort over a failed child emitted %d rows, want 0", n)
	}
	if !errors.Is(s.Err(), boom) {
		t.Fatalf("sort Err() = %v, want the child's failure", s.Err())
	}
}

// closeTracker records Close calls; Close is idempotent.
type closeTracker struct {
	rows   []Row
	pos    int
	row    Row
	closes int
}

func (c *closeTracker) Next() bool {
	if c.pos >= len(c.rows) {
		return false
	}
	c.row = c.rows[c.pos]
	c.pos++
	return true
}
func (c *closeTracker) Row() Row   { return c.row }
func (c *closeTracker) Err() error { return nil }
func (c *closeTracker) Close()     { c.closes++ }

// LIMIT must close its child the moment the take is exhausted — a consumer
// that got its rows and never calls Close must not leave a cursor (and its
// read transaction) pinned.
func TestLimitClosesChildOnExhaustion(t *testing.T) {
	child := &closeTracker{rows: []Row{{"v": VID(1)}, {"v": VID(2)}, {"v": VID(3)}}}
	l := NewLimit(child, 0, 1)
	if !l.Next() {
		t.Fatal("no rows")
	}
	if l.Next() {
		t.Fatal("LIMIT 1 emitted a second row")
	}
	if child.closes == 0 {
		t.Fatal("child was not closed when the take was exhausted")
	}
	// Repeated Next and an explicit Close stay safe (idempotent close).
	if l.Next() {
		t.Fatal("LIMIT 1 emitted a row after exhaustion")
	}
	l.Close()
}

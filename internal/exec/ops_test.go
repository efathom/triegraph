package exec

import (
	"math/rand"
	"sort"
	"testing"

	"triegraph/internal/kv"
)

// rowSource serves a static row list (test double for cursor/scan sources).
type rowSource struct {
	rows []Row
	pos  int
	row  Row
}

func newRowSource(rows []Row) *rowSource { return &rowSource{rows: rows} }

func (s *rowSource) Next() bool {
	if s.pos >= len(s.rows) {
		return false
	}
	s.row = s.rows[s.pos].clone()
	s.pos++
	return true
}

func (s *rowSource) Row() Row   { return s.row }
func (s *rowSource) Err() error { return nil }
func (s *rowSource) Close()     {}

// vidOf extracts the vertex id of a value (test convenience).
func vidOf(v Value) uint64 { u, _ := v.AsVID(); return u }

// rowKey canonicalizes a row for multiset comparison.
func rowKey(r Row) string {
	names := make([]string, 0, len(r))
	for k := range r {
		names = append(names, k)
	}
	sort.Strings(names)
	out := ""
	for _, k := range names {
		out += k + "=" + r[k].String() + ";"
	}
	return out
}

func collect(op Operator) []Row {
	var out []Row
	for op.Next() {
		out = append(out, op.Row().clone())
	}
	return out
}

func keysOf(rows []Row, key string) []uint64 {
	var out []uint64
	for _, r := range rows {
		out = append(out, vidOf(r[key]))
	}
	return out
}

func TestAggregateGroupBy(t *testing.T) {
	rows := []Row{
		{"g": VID(1), "v": VID(3)},
		{"g": VID(1), "v": VID(7)},
		{"g": VID(1), "v": VID(7)},
		{"g": VID(2), "v": VID(2)},
		{"g": VID(2), "v": VID(5)},
	}
	agg := NewAggregate(newRowSource(rows), []string{"g"}, []Agg{
		{Func: AggCount, Out: "cnt"},
		{Func: AggCountVar, Var: "v", Out: "cntv"},
		{Func: AggCountDistinct, Var: "v", Out: "cntd"},
		{Func: AggSum, Var: "v", Out: "sum"},
		{Func: AggMin, Var: "v", Out: "min"},
		{Func: AggMax, Var: "v", Out: "max"},
		{Func: AggAvg, Var: "v", Out: "avg"},
	})
	defer agg.Close()

	got := collect(agg)
	// Reference: group by g, computed by hand. avg is a float, as in Cypher:
	// integer division would report avg(3, 7, 7) as 5 rather than 5.67.
	want := map[uint64]Row{
		1: {"g": VID(1), "cnt": Int(3), "cntv": Int(3), "cntd": Int(2), "sum": Int(17), "min": VID(3), "max": VID(7), "avg": Float(17.0 / 3)},
		2: {"g": VID(2), "cnt": Int(2), "cntv": Int(2), "cntd": Int(2), "sum": Int(7), "min": VID(2), "max": VID(5), "avg": Float(3.5)},
	}
	if len(got) != 2 {
		t.Fatalf("got %d groups want 2", len(got))
	}
	for _, r := range got {
		w := want[vidOf(r["g"])]
		for _, k := range []string{"cnt", "cntv", "cntd", "sum", "min", "max", "avg"} {
			if Compare(r[k], w[k]) != 0 {
				t.Fatalf("group %d %s=%v want %v (row %v)", vidOf(r["g"]), k, r[k], w[k], r)
			}
		}
	}
}

func TestAggregateDistinctProjection(t *testing.T) {
	rows := []Row{{"a": VID(1), "b": VID(2)}, {"a": VID(1), "b": VID(2)}, {"a": VID(1), "b": VID(3)}, {"a": VID(2), "b": VID(2)}}
	agg := NewAggregate(newRowSource(rows), []string{"a", "b"}, nil)
	defer agg.Close()
	got := collect(agg)
	want := map[string]int{
		rowKey(Row{"a": VID(1), "b": VID(2)}): 1,
		rowKey(Row{"a": VID(1), "b": VID(3)}): 1,
		rowKey(Row{"a": VID(2), "b": VID(2)}): 1,
	}
	if len(got) != 3 {
		t.Fatalf("distinct rows=%d want 3", len(got))
	}
	for _, r := range got {
		if want[rowKey(r)] != 1 {
			t.Fatalf("unexpected distinct row %v", r)
		}
	}
}

func TestAggregateNullGroup(t *testing.T) {
	rows := []Row{{"v": VID(5)}, {"v": VID(5)}, {"v": VID(6)}}
	agg := NewAggregate(newRowSource(rows), []string{"g"}, []Agg{{Func: AggCount, Out: "c"}})
	defer agg.Close()
	// All rows share the null group; count = 3.
	got := collect(agg)
	if len(got) != 1 || vidOf(got[0]["c"]) != 3 {
		t.Fatalf("null group got %v want single group c=3", got)
	}
	if _, present := got[0]["g"]; present {
		t.Fatalf("null group must not bind g, got %v", got[0])
	}
}

// TestAggregateEmptyGlobal: global aggregation (no group-by) over empty
// input emits one row with aggregate defaults (count(*)=0), per Cypher
// semantics. Grouped aggregation over empty input emits zero rows.
func TestAggregateEmptyGlobal(t *testing.T) {
	agg := NewAggregate(newRowSource(nil), nil, []Agg{
		{Func: AggCount, Out: "c"},
		{Func: AggSum, Var: "v", Out: "s"},
		{Func: AggAvg, Var: "v", Out: "a"},
	})
	defer agg.Close()
	got := collect(agg)
	if len(got) != 1 || vidOf(got[0]["c"]) != 0 || vidOf(got[0]["s"]) != 0 || !got[0]["a"].IsNull() {
		t.Fatalf("empty global got %v want one row c=0,s=0,a=null", got)
	}

	agg2 := NewAggregate(newRowSource(nil), []string{"g"}, []Agg{{Func: AggCount, Out: "c"}})
	defer agg2.Close()
	if got2 := collect(agg2); len(got2) != 0 {
		t.Fatalf("empty grouped got %v want zero rows", got2)
	}
}

func TestHashJoinVsNestedLoop(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	mk := func(n int, max uint64) []Row {
		out := make([]Row, n)
		for i := range out {
			out[i] = Row{"k": VID(r.Uint64() % max), "x": VID(r.Uint64() % 20)}
		}
		return out
	}
	for trial := 0; trial < 25; trial++ {
		left := mk(r.Intn(30)+1, 10)
		right := mk(r.Intn(30)+1, 10)
		j := NewHashJoin(newRowSource(left), newRowSource(right), "k", "k")
		got := collect(j)
		j.Close()

		var want []Row
		for _, l := range left {
			for _, rw := range right {
				if Compare(l["k"], rw["k"]) == 0 {
					m := l.clone()
					m["x"] = rw["x"]
					want = append(want, m)
				}
			}
		}
		gotMap, wantMap := map[string]int{}, map[string]int{}
		for _, rw := range got {
			gotMap[rowKey(rw)]++
		}
		for _, rw := range want {
			wantMap[rowKey(rw)]++
		}
		for k, c := range wantMap {
			if gotMap[k] != c {
				t.Fatalf("trial %d: join missing/extra %s: got %d want %d", trial, k, gotMap[k], c)
			}
		}
		if len(gotMap) != len(wantMap) {
			t.Fatalf("trial %d: got %d distinct rows want %d", trial, len(gotMap), len(wantMap))
		}
	}
}

func TestHashJoinUnboundKeyNeverMatches(t *testing.T) {
	left := []Row{{"k": VID(1), "x": VID(10)}, {"x": VID(99)}} // second row has no join key
	right := []Row{{"k": VID(1), "y": VID(7)}, {"k": VID(2), "y": VID(8)}}
	j := NewHashJoin(newRowSource(left), newRowSource(right), "k", "k")
	defer j.Close()
	got := collect(j)
	if len(got) != 1 || vidOf(got[0]["y"]) != 7 {
		t.Fatalf("got %v want single joined row y=7", got)
	}
}

func TestSortMultiKey(t *testing.T) {
	r := rand.New(rand.NewSource(13))
	rows := make([]Row, 200)
	for i := range rows {
		rows[i] = Row{"a": VID(r.Uint64() % 8), "b": VID(r.Uint64() % 5)}
	}
	s := NewSort(newRowSource(rows), []string{"a", "b"}, []bool{false, true}) // a asc, b desc
	got := keysOf(collect(s), "a")
	if !sort.SliceIsSorted(got, func(i, j int) bool { return got[i] < got[j] }) {
		t.Fatalf("a not ascending: %v", got)
	}
	// Within equal a, b must be descending.
	prevA, prevB := uint64(0), uint64(0)
	first := true
	s2 := NewSort(newRowSource(rows), []string{"a", "b"}, []bool{false, true})
	defer s2.Close()
	for s2.Next() {
		rw := s2.Row()
		if !first {
			if vidOf(rw["a"]) == prevA && vidOf(rw["b"]) > prevB {
				t.Fatalf("b not descending within group a=%d: %d then %d", prevA, prevB, vidOf(rw["b"]))
			}
		}
		prevA, prevB, first = vidOf(rw["a"]), vidOf(rw["b"]), false
	}

	// Compare against an independent sort.Slice reference.
	want := make([]Row, len(rows))
	copy(want, rows)
	sort.SliceStable(want, func(i, j int) bool {
		if Compare(want[i]["a"], want[j]["a"]) != 0 {
			return Compare(want[i]["a"], want[j]["a"]) < 0
		}
		return Compare(want[i]["b"], want[j]["b"]) > 0
	})
	gotRows := collect(NewSort(newRowSource(rows), []string{"a", "b"}, []bool{false, true}))
	for i := range want {
		if Compare(gotRows[i]["a"], want[i]["a"]) != 0 || Compare(gotRows[i]["b"], want[i]["b"]) != 0 {
			t.Fatalf("row %d got (%v,%v) want (%v,%v)", i, gotRows[i]["a"], gotRows[i]["b"], want[i]["a"], want[i]["b"])
		}
	}
}

func TestLimitSkipTake(t *testing.T) {
	rows := []Row{{"v": VID(1)}, {"v": VID(2)}, {"v": VID(3)}, {"v": VID(4)}, {"v": VID(5)}}
	cases := []struct {
		skip, take uint64
		want       []uint64
	}{
		{0, 3, []uint64{1, 2, 3}},
		{2, 3, []uint64{3, 4, 5}},
		{4, 3, []uint64{5}},
		{9, 3, nil},
		{0, 0, nil},
		{2, 0, nil},
	}
	for _, c := range cases {
		l := NewLimit(newRowSource(rows), c.skip, c.take)
		got := keysOf(collect(l), "v")
		l.Close()
		if len(got) != len(c.want) {
			t.Fatalf("skip=%d take=%d got %v want %v", c.skip, c.take, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("skip=%d take=%d got %v want %v", c.skip, c.take, got, c.want)
			}
		}
	}
}

func TestOptionalLeftOuter(t *testing.T) {
	// Left-outer: every left row matched by the right subplan merges; a left
	// row whose subplan yields nothing is emitted alone (right bindings
	// absent = null).
	left := []Row{{"a": VID(1)}, {"a": VID(2)}, {"a": VID(3)}}
	op := NewOptional(newRowSource(left), func() Operator {
		return newRowSource([]Row{{"b": VID(7)}, {"b": VID(8)}})
	})
	got := collect(op)
	op.Close()
	if len(got) != 6 {
		t.Fatalf("got %d rows want 6 (3 left rows x 2 merged)", len(got))
	}
	for _, r := range got {
		if vidOf(r["a"]) != 1 && vidOf(r["a"]) != 2 && vidOf(r["a"]) != 3 {
			t.Fatalf("left var a=%d not preserved", vidOf(r["a"]))
		}
		if vidOf(r["b"]) != 7 && vidOf(r["b"]) != 8 {
			t.Fatalf("right var b=%d not bound", vidOf(r["b"]))
		}
	}

	// No-match case: the subplan yields nothing -> left row alone, b null.
	op2 := NewOptional(newRowSource([]Row{{"a": VID(9)}}), func() Operator {
		return newRowSource(nil)
	})
	got2 := collect(op2)
	op2.Close()
	if len(got2) != 1 {
		t.Fatalf("empty right: got %d rows want 1", len(got2))
	}
	if vidOf(got2[0]["a"]) != 9 {
		t.Fatalf("empty right: a=%d want 9", vidOf(got2[0]["a"]))
	}
	if _, present := got2[0]["b"]; present {
		t.Fatalf("empty right: b must be absent (null), got %v", got2[0])
	}

	// Mixed: some left rows match, others do not.
	var calls int
	op3 := NewOptional(newRowSource([]Row{{"a": VID(1)}, {"a": VID(2)}}), func() Operator {
		calls++
		if calls == 1 {
			return newRowSource(nil) // a=1 -> alone
		}
		return newRowSource([]Row{{"b": VID(5)}}) // a=2 -> merged
	})
	got3 := collect(op3)
	op3.Close()
	if len(got3) != 2 {
		t.Fatalf("mixed: got %d rows want 2", len(got3))
	}
	if vidOf(got3[0]["a"]) != 1 {
		t.Fatalf("mixed: first row must be a=1 alone, got %v", got3[0])
	}
	if _, present := got3[0]["b"]; present {
		t.Fatalf("mixed: a=1 b must be null, got %v", got3[0])
	}
	if vidOf(got3[1]["a"]) != 2 || vidOf(got3[1]["b"]) != 5 {
		t.Fatalf("mixed: second row must be a=2,b=5, got %v", got3[1])
	}
}

func TestMergeNode(t *testing.T) {
	st, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	const pid = 1
	person := []uint16{1} // label id 1 = Person

	// Run the same MERGE twice over two unbound rows: first run creates one
	// vertex (row 1 creates, row 2 matches it); second run must be a no-op
	// match. Verify the bound vid is identical across runs and that only one
	// Person vertex exists.
	var vidRun1, vidRun2 []uint64
	for run := 0; run < 2; run++ {
		if err := st.Update(func(x *kv.Txn) error {
			m := NewMergeNode(newRowSource([]Row{{}, {}}), NewKVWriteSource(x), pid, "v", person)
			got := collect(m)
			if err := m.Err(); err != nil {
				return err
			}
			if len(got) != 2 {
				t.Fatalf("run %d: got %d rows want 2", run, len(got))
			}
			for _, r := range got {
				if _, bound := r["v"]; !bound {
					t.Fatalf("run %d: v not bound in %v", run, r)
				}
			}
			if run == 0 {
				vidRun1 = keysOf(got, "v")
			} else {
				vidRun2 = keysOf(got, "v")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	if len(vidRun1) != 2 || vidRun1[0] != vidRun1[1] {
		t.Fatalf("run 1: both rows must bind the same created vertex, got %v", vidRun1)
	}
	if vidRun2[0] != vidRun1[0] || vidRun2[1] != vidRun1[0] {
		t.Fatalf("run 2 must match run 1's vertex: run1=%v run2=%v", vidRun1, vidRun2)
	}

	if err := st.ViewAt(0, func(x *kv.Txn) error {
		verts, err := x.LabelVertices(pid, 1)
		if err != nil {
			return err
		}
		if len(verts) != 1 || verts[0] != vidRun1[0] {
			t.Fatalf("Person label has %v, want exactly [%d]", verts, vidRun1[0])
		}
		exists, err := x.VertexExists(pid, vidRun1[0])
		if err != nil || !exists {
			t.Fatalf("VertexExists=%v,%v want true,nil", exists, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMergeNodePreBoundNoWrite(t *testing.T) {
	st, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	const pid = 2
	if err := st.Update(func(x *kv.Txn) error {
		m := NewMergeNode(newRowSource([]Row{{"v": VID(42)}, {"v": VID(42)}}), NewKVWriteSource(x), pid, "v", []uint16{5})
		got := collect(m)
		if err := m.Err(); err != nil {
			return err
		}
		if len(got) != 2 || vidOf(got[0]["v"]) != 42 || vidOf(got[1]["v"]) != 42 {
			t.Fatalf("pre-bound MERGE must pass through: got %v", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// No vertex was created.
	if err := st.ViewAt(0, func(x *kv.Txn) error {
		verts, err := x.LabelVertices(pid, 5)
		if err != nil {
			return err
		}
		if len(verts) != 0 {
			t.Fatalf("no vertices should exist, got %v", verts)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

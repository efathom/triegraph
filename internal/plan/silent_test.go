package plan

import (
	"strings"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// openTestStore builds a store with Person vertices 1..3, A-edges 1->2 and
// B-edges 1->3. Person = 1, A = 2, B = 3 under testCatalog(t, "Person", "A", "B").
func openTestStore(t *testing.T) *kv.Store {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const pid = uint32(1)
	if err := s.Update(func(x *kv.Txn) error {
		for v := uint64(1); v <= 3; v++ {
			if err := x.CreateVertex(pid, v, []uint16{1}); err != nil {
				return err
			}
		}
		if err := x.SetEdgeLocal(pid, 1, 2, 2, 0, nil); err != nil { // A: 1->2
			return err
		}
		return x.SetEdgeLocal(pid, 1, 3, 3, 0, nil) // B: 1->3
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

func typeStats() StaticStats {
	return StaticStats{
		Labels: map[uint16]float64{1: 3}, ETypes: map[uint16]float64{2: 1, 3: 1},
		OutDeg: map[uint16]float64{2: 1, 3: 1}, InDeg: map[uint16]float64{2: 1, 3: 1}, Vertices: 3,
	}
}

// runQuery compiles q the way the server does — cursor source over the
// UNION of the plan's edge types — and returns the (a, b) vid pairs.
func runQuery(t *testing.T, s *kv.Store, cat *fakeCatalog, q string) [][2]uint64 {
	t.Helper()
	const pid = uint32(1)
	st := mustParse(t, q)
	n, err := Build(st, cat, typeStats())
	if err != nil {
		t.Fatalf("Build(%q): %v", q, err)
	}
	var out [][2]uint64
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		src := exec.NewKVCursorSource(s, 0, pid, planEdgeTypesOf(n))
		defer src.Close()
		op, err := Compile(n, Env{
			Cursors: src,
			Props:   exec.NewKVPropertySource(x, pid),
			Labels:  exec.NewKVLabelSource(x, pid),
			Txn:     x, PID: pid, Cat: cat,
		})
		if err != nil {
			return err
		}
		defer op.Close()
		for op.Next() {
			r := op.Row()
			a, aok := r["a"].AsVID()
			b, bok := r["b"].AsVID()
			if !aok || !bok {
				t.Fatalf("row %v has unbound columns", r)
			}
			out = append(out, [2]uint64{a, b})
		}
		return op.Err()
	}); err != nil {
		t.Fatalf("Run(%q): %v", q, err)
	}
	return out
}

// planEdgeTypesOf mirrors the server's union collection (server package is
// out of scope to import for a test helper).
func planEdgeTypesOf(n Node) []uint16 {
	var out []uint16
	seen := map[uint16]bool{}
	add := func(ets []uint16) {
		for _, et := range ets {
			if !seen[et] {
				seen[et] = true
				out = append(out, et)
			}
		}
	}
	var walk func(Node)
	walk = func(x Node) {
		if x == nil {
			return
		}
		switch t := x.(type) {
		case *ExpandOp:
			add(t.Types)
		case *Intersect:
			for _, leg := range t.Via {
				add(leg.Types)
			}
		}
		for _, c := range Children(x) {
			walk(c)
		}
	}
	walk(n)
	return out
}

// MATCH-[:A]-> and MATCH-[:B]-> over the same graph must return different
// neighbours, even though both compile against one source built over {A,B}.
// Before per-leg filtering, both returned both neighbours.
func TestEdgeTypePredicateFiltersExpand(t *testing.T) {
	s := openTestStore(t)
	cat := testCatalog(t, "Person", "A", "B")

	gotA := runQuery(t, s, cat, "MATCH (a:Person)-[:A]->(b:Person) RETURN a, b")
	if len(gotA) != 1 || gotA[0] != [2]uint64{1, 2} {
		t.Fatalf("[:A] returned %v, want [[1 2]]", gotA)
	}

	gotB := runQuery(t, s, cat, "MATCH (a:Person)-[:B]->(b:Person) RETURN a, b")
	if len(gotB) != 1 || gotB[0] != [2]uint64{1, 3} {
		t.Fatalf("[:B] returned %v, want [[1 3]]", gotB)
	}
}

// A two-leg binding carries each leg's own types into the plan.
func TestIntersectLegsCarryTypes(t *testing.T) {
	st := mustParse(t, "MATCH (a:Person)-[:A]->(b:Person)-[:B]->(c:Person)-[:C]->(a:Person) RETURN a, b, c")
	n, err := Build(st, testCatalog(t, "Person", "A", "B", "C"), typeStats())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	var walk func(Node)
	walk = func(x Node) {
		if x == nil {
			return
		}
		if in, ok := x.(*Intersect); ok {
			found = true
			if len(in.Via) != 2 {
				t.Fatalf("legs = %d, want 2", len(in.Via))
			}
			// A = 2, B = 3, C = 4 under the test catalog: the third
			// variable binds from b over [:B] and from a over [:C].
			got := map[string][]uint16{}
			for _, l := range in.Via {
				got[l.Var] = l.Types
			}
			if len(got["b"]) != 1 || got["b"][0] != 3 {
				t.Errorf("leg b types = %v, want [3] ([:B])", got["b"])
			}
			if len(got["a"]) != 1 || got["a"][0] != 4 {
				t.Errorf("leg a types = %v, want [4] ([:C])", got["a"])
			}
		}
		for _, c := range Children(x) {
			walk(c)
		}
	}
	walk(n)
	if !found {
		t.Fatal("no Intersect in the plan for a triangle's third variable")
	}
}

func buildErr(t *testing.T, q string, names ...string) error {
	t.Helper()
	st := mustParse(t, q)
	_, err := Build(st, testCatalog(t, names...), StaticStats{})
	return err
}

func TestOptionalMatchIsRejected(t *testing.T) {
	err := buildErr(t, "OPTIONAL MATCH (a:Person) RETURN a", "Person")
	if err == nil || !strings.Contains(err.Error(), "OPTIONAL MATCH") {
		t.Fatalf("err = %v, want an explicit OPTIONAL MATCH rejection", err)
	}
}

func TestMergeSetActionsAreRejected(t *testing.T) {
	for _, tc := range []struct{ q, want string }{
		{"MERGE (a:Person) ON MATCH SET a.name = 'x' RETURN a", "ON MATCH SET"},
		{"MERGE (a:Person) ON CREATE SET a.name = 'x' RETURN a", "ON CREATE SET"},
	} {
		err := buildErr(t, tc.q, "Person")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: err = %v, want %q named", tc.q, err, tc.want)
		}
	}
}

func TestUnsupportedWritesNameTheConstruct(t *testing.T) {
	for _, tc := range []struct{ q, want string }{
		{"MATCH (a:Person) RETURN a UNION MATCH (a:Person) RETURN a", "UNION"},
		{"MATCH (a:Person) RETURN a UNION ALL MATCH (a:Person) RETURN a", "UNION ALL"},
		{"CREATE (a:Person) RETURN a", "CREATE"},
		{"MATCH (a:Person) DELETE a RETURN a", "DELETE"},
		{"MATCH (a:Person) SET a.name = 'x' RETURN a", "SET"},
		{"MATCH (a:Person) REMOVE a:Person RETURN a", "REMOVE"},
	} {
		err := buildErr(t, tc.q, "Person")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: err = %v, want %q named", tc.q, err, tc.want)
		}
	}
}

// UNWIND over a non-list shape used to fail on the first row at run time —
// after the query had already started succeeding. It is a compile error now.
func TestUnwindOverNonListShapeIsACompileError(t *testing.T) {
	st := mustParse(t, "UNWIND x AS y RETURN y")
	n, err := Build(st, testCatalog(t), StaticStats{})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if _, err := Compile(n, Env{}); err == nil || !strings.Contains(err.Error(), "UNWIND") {
		t.Fatalf("err = %v, want an explicit UNWIND rejection at compile time", err)
	}
}

func TestUnwindOverListShapesCompiles(t *testing.T) {
	for _, q := range []string{
		"UNWIND [1, 2] AS y RETURN y",
		"UNWIND $ids AS y RETURN y",
	} {
		st := mustParse(t, q)
		n, err := Build(st, testCatalog(t), StaticStats{})
		if err != nil {
			t.Fatalf("Build(%q): %v", q, err)
		}
		if _, err := Compile(n, Env{Params: map[string]any{}}); err != nil {
			t.Fatalf("Compile(%q): %v", q, err)
		}
	}
}

// A RelationshipUniqueness check that cannot read vertex endpoints must
// fail the query, not wave the row through unchecked.
func TestRelUniqueRejectsNonVertexRows(t *testing.T) {
	in := &fakeRows{rows: []exec.Row{{"a": exec.VID(1), "b": exec.VID(2)}}}
	op, err := compileRelUnique(in, &RelUnique{Rels: []RelRef{
		{From: "a", To: "b"},
		{From: "a", To: "missing"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if op.Next() {
		t.Fatal("RelUnique passed a row with unbound endpoints through")
	}
	if op.Err() == nil || !strings.Contains(op.Err().Error(), "RelationshipUniqueness") {
		t.Fatalf("Err() = %v, want an explicit RelationshipUniqueness failure", op.Err())
	}
}

// DISTINCT/ORDER BY/SKIP/LIMIT plan shape: DISTINCT groups, ORDER sorts,
// SKIP/LIMIT bounds — over the plan nodes, not just the engine.
func TestDistinctOrderSkipLimitPlanShape(t *testing.T) {
	st := mustParse(t, "MATCH (a:Person) RETURN DISTINCT a ORDER BY a SKIP 1 LIMIT 2")
	n, err := Build(st, testCatalog(t, "Person"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	ex := Explain(n)
	for _, want := range []string{"Aggregate", "Sort", "Limit"} {
		if !strings.Contains(ex, want) {
			t.Errorf("EXPLAIN lacks %s:\n%s", want, ex)
		}
	}
}

type fakeRows struct {
	rows []exec.Row
	pos  int
	row  exec.Row
}

func (f *fakeRows) Next() bool {
	if f.pos >= len(f.rows) {
		return false
	}
	f.row = f.rows[f.pos]
	f.pos++
	return true
}
func (f *fakeRows) Row() exec.Row { return f.row }
func (f *fakeRows) Err() error    { return nil }
func (f *fakeRows) Close()        {}

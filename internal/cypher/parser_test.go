package cypher

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func mustParse(t *testing.T, text string) *Statement {
	t.Helper()
	st, err := Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	return st
}

func firstClause(t *testing.T, st *Statement) Clause {
	t.Helper()
	if len(st.Clauses) == 0 {
		t.Fatal("no clauses")
	}
	return st.Clauses[0]
}

func asVar(t *testing.T, e Expr) string {
	t.Helper()
	v, ok := e.(*Variable)
	if !ok {
		t.Fatalf("expected Variable, got %T", e)
	}
	return v.Name
}

func asLiteral(t *testing.T, e Expr) any {
	t.Helper()
	l, ok := e.(*Literal)
	if !ok {
		t.Fatalf("expected Literal, got %T", e)
	}
	return l.Value
}

func TestParseBasicMatchReturn(t *testing.T) {
	st := mustParse(t, "MATCH (n:Person) RETURN n")
	m := firstClause(t, st).(*Match)
	if m.Optional {
		t.Fatal("match should not be optional")
	}
	if len(m.Patterns) != 1 || len(m.Patterns[0].Parts) != 1 {
		t.Fatalf("expected one pattern part, got %+v", m.Patterns)
	}
	n := m.Patterns[0].Parts[0].Nodes[0]
	if n.Variable != "n" || len(n.Labels) != 1 || n.Labels[0] != "Person" {
		t.Fatalf("bad node pattern: %+v", n)
	}
	ret := st.Clauses[len(st.Clauses)-1].(*Return)
	if len(ret.Items) != 1 || ret.Items[0].Alias != "" {
		t.Fatalf("bad return items: %+v", ret.Items)
	}
	if got := asVar(t, ret.Items[0].Expr); got != "n" {
		t.Fatalf("return expr var = %q", got)
	}
}

func TestParseRelationshipDirections(t *testing.T) {
	for _, tc := range []struct {
		text string
		want Direction
	}{
		{"MATCH (a)-[:KNOWS]->(b) RETURN a", DirOut},
		{"MATCH (a)<-[r:FOLLOWS]-(b) RETURN a", DirIn},
		{"MATCH (a)-[r:R]-(b) RETURN a", DirBoth},
		{"MATCH (a)-[r]->(b) RETURN a", DirOut},
	} {
		st := mustParse(t, tc.text)
		m := firstClause(t, st).(*Match)
		part := m.Patterns[0].Parts[0]
		if len(part.Rels) != 1 {
			t.Fatalf("%s: want 1 rel, got %d", tc.text, len(part.Rels))
		}
		if part.Rels[0].Dir != tc.want {
			t.Fatalf("%s: dir = %v, want %v", tc.text, part.Rels[0].Dir, tc.want)
		}
	}
}

func TestParseVariableLengthRanges(t *testing.T) {
	for _, tc := range []struct {
		text     string
		min, max int64
		hasMin   bool
		hasMax   bool
	}{
		{"MATCH (a)-[:R*]->(b) RETURN a", 0, 0, false, false},
		{"MATCH (a)-[:R*3]->(b) RETURN a", 3, 3, true, true},
		{"MATCH (a)-[:R*1..3]->(b) RETURN a", 1, 3, true, true},
		{"MATCH (a)-[:R*1..]->(b) RETURN a", 1, 0, true, false},
		{"MATCH (a)-[:R*..3]->(b) RETURN a", 0, 3, false, true},
	} {
		st := mustParse(t, tc.text)
		m := firstClause(t, st).(*Match)
		r := m.Patterns[0].Parts[0].Rels[0]
		if r.Range == nil {
			t.Fatalf("%s: nil range", tc.text)
		}
		if tc.hasMin != (r.Range.Min != nil) || tc.hasMax != (r.Range.Max != nil) {
			t.Fatalf("%s: range = %+v, want min?%v max?%v", tc.text, r.Range, tc.hasMin, tc.hasMax)
		}
		if tc.hasMin && *r.Range.Min != tc.min {
			t.Fatalf("%s: min = %d, want %d", tc.text, *r.Range.Min, tc.min)
		}
		if tc.hasMax && *r.Range.Max != tc.max {
			t.Fatalf("%s: max = %d, want %d", tc.text, *r.Range.Max, tc.max)
		}
	}
}

func TestParseWherePredicates(t *testing.T) {
	st := mustParse(t, `MATCH (n:Person) WHERE n.age > 30 AND n.name = 'Alice' RETURN n`)
	m := firstClause(t, st).(*Match)
	if m.Where == nil {
		t.Fatal("expected WHERE")
	}
	and, ok := (m.Where).(*Binary)
	if !ok || and.Op != "AND" {
		t.Fatalf("expected AND, got %#v", m.Where)
	}
	cmp, ok := and.L.(*Comparison)
	if !ok || cmp.Op != ">" {
		t.Fatalf("expected comparison >, got %#v", and.L)
	}
	prop, ok := cmp.L.(*Property)
	if !ok || asVar(t, prop.Base) != "n" || prop.Prop != "age" {
		t.Fatalf("bad comparison L: %#v", cmp.L)
	}
	if got := asLiteral(t, cmp.R); got != int64(30) {
		t.Fatalf("literal = %v", got)
	}
	cmp2, ok := and.R.(*Comparison)
	if !ok || cmp2.Op != "=" {
		t.Fatalf("expected = comparison, got %#v", and.R)
	}
	if got := asLiteral(t, cmp2.R); got != "Alice" {
		t.Fatalf("literal = %v", got)
	}
}

func TestParseExpressionPrecedence(t *testing.T) {
	st := mustParse(t, "RETURN 1 + 2 * 3 - 4")
	ret := firstClause(t, st).(*Return)
	e := ret.Items[0].Expr
	outer, ok := e.(*Binary)
	if !ok || outer.Op != "-" {
		t.Fatalf("expected outer '-', got %#v", e)
	}
	add, ok := outer.L.(*Binary)
	if !ok || add.Op != "+" {
		t.Fatalf("expected inner '+', got %#v", outer.L)
	}
	if asLiteral(t, add.L) != int64(1) {
		t.Fatalf("1 should be added first")
	}
	mul, ok := add.R.(*Binary)
	if !ok || mul.Op != "*" || asLiteral(t, mul.L) != int64(2) || asLiteral(t, mul.R) != int64(3) {
		t.Fatalf("expected 2*3, got %#v", add.R)
	}
	if asLiteral(t, outer.R) != int64(4) {
		t.Fatalf("bad outer R")
	}
}

func TestParseReturnModifiers(t *testing.T) {
	st := mustParse(t, "MATCH (n) RETURN DISTINCT n.name AS name ORDER BY name DESC SKIP 5 LIMIT 10")
	ret := st.Clauses[len(st.Clauses)-1].(*Return)
	if !ret.Distinct {
		t.Fatal("want DISTINCT")
	}
	it := ret.Items[0]
	if it.Alias != "name" {
		t.Fatalf("alias = %q", it.Alias)
	}
	if len(ret.OrderBy) != 1 || !ret.OrderBy[0].Desc {
		t.Fatalf("order by: %+v", ret.OrderBy)
	}
	if ret.Skip == nil || *ret.Skip != 5 {
		t.Fatalf("skip = %+v", ret.Skip)
	}
	if ret.Lim == nil || *ret.Lim != 10 {
		t.Fatalf("limit = %+v", ret.Lim)
	}
}

func TestParseAggregations(t *testing.T) {
	st := mustParse(t, "MATCH (n) RETURN count(*), count(DISTINCT n.x), sum(n.y) AS s")
	ret := st.Clauses[len(st.Clauses)-1].(*Return)
	if len(ret.Items) != 3 {
		t.Fatalf("items = %d", len(ret.Items))
	}
	if _, ok := (ret.Items[0].Expr).(*CountAll); !ok {
		t.Fatal("count(*)")
	}
	f := ret.Items[1].Expr
	call, ok := f.(*FuncCall)
	if !ok {
		t.Fatalf("count distinct: got %T", f)
	}
	if !call.Distinct || call.Name != "count" {
		t.Fatalf("count distinct = %+v", call)
	}
	if got := asVar(t, call.Args[0].(*Property).Base); got != "n" {
		t.Fatalf("count arg base = %q", got)
	}
	if call.Args[0].(*Property).Prop != "x" {
		t.Fatalf("count arg prop = %q", call.Args[0].(*Property).Prop)
	}
	if ret.Items[2].Alias != "s" {
		t.Fatalf("alias = %q", ret.Items[2].Alias)
	}
}

func TestParseUnwind(t *testing.T) {
	st := mustParse(t, "UNWIND [1, 2, 3] AS x RETURN x")
	u := firstClause(t, st).(*Unwind)
	if u.As != "x" {
		t.Fatalf("as = %q", u.As)
	}
	ll, ok := u.Expr.(*ListLit)
	if !ok || len(ll.Items) != 3 {
		t.Fatalf("unwind expr = %#v", u.Expr)
	}
}

func TestParseCreateMergeSetDeleteRemove(t *testing.T) {
	st := mustParse(t, "CREATE (n:Person {name: 'x'})")
	c := firstClause(t, st).(*Create)
	n := c.Patterns[0].Parts[0].Nodes[0]
	if got := asLiteral(t, n.Props["name"]); got != "x" {
		t.Fatalf("prop = %v", got)
	}

	st = mustParse(t, "MERGE (a:Person {id: $id}) ON MATCH SET a.name = $n ON CREATE SET a.count = 0")
	mg := firstClause(t, st).(*Merge)
	if mg.Part.Nodes[0].Variable != "a" {
		t.Fatalf("merge part = %+v", mg.Part)
	}
	if len(mg.OnMatch) != 1 || len(mg.OnCreate) != 1 {
		t.Fatalf("actions = %d/%d", len(mg.OnMatch), len(mg.OnCreate))
	}
	if mg.OnCreate[0].Kind != SetProp || asLiteral(t, mg.OnCreate[0].Value) != int64(0) {
		t.Fatalf("on create = %+v", mg.OnCreate[0])
	}

	// A relationship MERGE parses; the planner decides what it supports.
	st = mustParse(t, "MATCH (a), (b) MERGE (a)-[r:R {w: 1}]->(b)")
	mg = st.Clauses[1].(*Merge)
	if len(mg.Part.Nodes) != 2 || len(mg.Part.Rels) != 1 || mg.Part.Rels[0].Variable != "r" {
		t.Fatalf("relationship merge part = %+v", mg.Part)
	}

	st = mustParse(t, "MATCH (n) SET n.age = 42, n += {a: 1}, n:Other RETURN n")
	set := st.Clauses[1].(*Set)
	if len(set.Items) != 3 || set.Items[0].Kind != SetProp || set.Items[1].Kind != SetVar || !set.Items[1].Add || set.Items[2].Kind != SetLabels {
		t.Fatalf("set items = %+v", set.Items)
	}

	st = mustParse(t, "MATCH (n) DETACH DELETE n")
	d := st.Clauses[1].(*Delete)
	if !d.Detach || len(d.Exprs) != 1 {
		t.Fatalf("delete = %+v", d)
	}

	st = mustParse(t, "MATCH (n) REMOVE n.age, n:Bad")
	rm := st.Clauses[1].(*Remove)
	if len(rm.Items) != 2 || rm.Items[0].Kind != RemoveProp || rm.Items[1].Kind != RemoveLabel {
		t.Fatalf("remove = %+v", rm.Items)
	}
}

func TestParseWithAndUnion(t *testing.T) {
	st := mustParse(t, "MATCH (n) WITH n WHERE n.x > 0 RETURN n")
	if _, ok := st.Clauses[1].(*With); !ok {
		t.Fatalf("expected WITH, got %T", st.Clauses[1])
	}
	w := st.Clauses[1].(*With)
	if w.Where == nil {
		t.Fatal("WITH should have WHERE")
	}

	st = mustParse(t, "MATCH (n) RETURN n UNION ALL MATCH (m) RETURN m")
	if len(st.Unions) != 1 || !st.Unions[0].All {
		t.Fatalf("unions = %+v", st.Unions)
	}
	if len(st.Unions[0].Clauses) != 2 {
		t.Fatalf("union clauses = %d", len(st.Unions[0].Clauses))
	}
}

func TestParseLiteralsAndOps(t *testing.T) {
	cases := []struct {
		text string
		want any
	}{
		{"RETURN 42", int64(42)},
		{"RETURN 3.5", 3.5},
		{"RETURN 0x1F", int64(31)},
		{"RETURN 'hi'", "hi"},
		{"RETURN true", true},
		{"RETURN null", nil},
	}
	for _, tc := range cases {
		st := mustParse(t, tc.text)
		ret := firstClause(t, st).(*Return)
		if got := asLiteral(t, ret.Items[0].Expr); got != tc.want {
			t.Fatalf("%s: got %v (%T), want %v", tc.text, got, got, tc.want)
		}
	}

	st := mustParse(t, "MATCH (n) WHERE n.x IN [1, 2] AND n.y IS NOT NULL AND n.s STARTS WITH 'A' RETURN n")
	m := firstClause(t, st).(*Match)
	and := (m.Where).(*Binary)
	in, ok := and.L.(*Binary).L.(*In)
	if !ok {
		t.Fatalf("expected IN, got %#v", and.L.(*Binary).L)
	}
	if _, ok := in.List.(*ListLit); !ok {
		t.Fatalf("IN list = %#v", in.List)
	}
	isnull := and.L.(*Binary).R.(*IsNull)
	if !isnull.Not {
		t.Fatal("IS NOT NULL")
	}

	st = mustParse(t, "RETURN [1, 2, 3][1], [1, 2, 3][0..2], $p, -x")
	ret := firstClause(t, st).(*Return)
	if _, ok := (ret.Items[0].Expr).(*Index); !ok {
		t.Fatalf("index = %T", ret.Items[0].Expr)
	}
	if _, ok := (ret.Items[1].Expr).(*Slice); !ok {
		t.Fatalf("slice = %T", ret.Items[1].Expr)
	}
	if p, ok := (ret.Items[2].Expr).(*Parameter); !ok || p.Name != "p" {
		t.Fatalf("param = %#v", ret.Items[2].Expr)
	}
	un := (ret.Items[3].Expr).(*Unary)
	if un.Op != "-" {
		t.Fatalf("unary = %+v", un)
	}
}

func TestParseLabelCheck(t *testing.T) {
	st := mustParse(t, "MATCH (n) WHERE n:Person:Admin RETURN n")
	m := firstClause(t, st).(*Match)
	lc, ok := (m.Where).(*LabelCheck)
	if !ok || len(lc.Labels) != 2 {
		t.Fatalf("label check = %#v", m.Where)
	}
}

func TestParseEscapedIdentifier(t *testing.T) {
	st := mustParse(t, "MATCH (`select`:T) RETURN `select`")
	m := firstClause(t, st).(*Match)
	if m.Patterns[0].Parts[0].Nodes[0].Variable != "select" {
		t.Fatalf("escaped var = %q", m.Patterns[0].Parts[0].Nodes[0].Variable)
	}
	ret := st.Clauses[len(st.Clauses)-1].(*Return)
	if got := asVar(t, ret.Items[0].Expr); got != "select" {
		t.Fatalf("escaped return = %q", got)
	}
}

func TestParseErrors(t *testing.T) {
	// Syntax errors (recoverable via LL) -> KindSyntax.
	for _, text := range []string{
		"MATCH (n RETURN n",
		"RETURN",
		"MATCH (n) RETURN n WHERE",
	} {
		_, err := Parse(text)
		if err == nil {
			t.Fatalf("%q: expected error", text)
		}
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindSyntax {
			t.Fatalf("%q: err = %v (want KindSyntax)", text, err)
		}
		if e.Line < 1 || e.Col < 1 {
			t.Fatalf("%q: bad position %d:%d", text, e.Line, e.Col)
		}
	}

	// Unsupported M1 features -> KindUnsupported with a hint.
	//
	// CALL is no longer in this list: M3-6 implemented it. `CALL db.labels()`
	// is still rejected, but now for the reason that applies to every CALL —
	// it names no YIELD columns — which is asserted just below rather than
	// here, because the message no longer mentions M1 and should not.
	for _, text := range []string{
		"MATCH (n) RETURN CASE WHEN n.x > 0 THEN 1 END",
		"RETURN [x IN [1, 2] | x * 2]",
	} {
		_, err := Parse(text)
		if err == nil {
			t.Fatalf("%q: expected error", text)
		}
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindUnsupported {
			t.Fatalf("%q: err = %v (want KindUnsupported)", text, err)
		}
		if !strings.Contains(e.Msg, "M1") {
			t.Fatalf("%q: msg %q should mention M1", text, e.Msg)
		}
	}

	// A CALL naming no YIELD columns is rejected as unsupported, whatever the
	// procedure: the parser does not know which procedures exist, so it
	// cannot say "unknown procedure" — that is the planner's error. What it
	// can say is that YIELD is required.
	for _, text := range []string{
		"CALL db.labels()",
		"CALL triegraph.wcc({})",
	} {
		_, err := Parse(text)
		if err == nil {
			t.Fatalf("%q: expected error", text)
		}
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindUnsupported {
			t.Fatalf("%q: err = %v (want KindUnsupported)", text, err)
		}
		if !strings.Contains(e.Msg, "YIELD") {
			t.Fatalf("%q: msg %q should name YIELD", text, e.Msg)
		}
	}
}

func TestParseMultiPartQuery(t *testing.T) {
	st := mustParse(t, "MATCH (a) MATCH (b) WHERE a.x = b.x RETURN a, b")
	if len(st.Clauses) != 3 {
		t.Fatalf("clauses = %d: %T", len(st.Clauses), st.Clauses)
	}
	m2, ok := st.Clauses[1].(*Match)
	if !ok {
		t.Fatalf("second clause = %T", st.Clauses[1])
	}
	if m2.Where == nil {
		t.Fatal("WHERE should attach to the second MATCH")
	}
}

// TestParseLimitValidation: non-literal / negative / float SKIP/LIMIT are
// rejected with a classified error (never a panic — regression for the
// nil-assertion crash).
func TestParseLimitValidation(t *testing.T) {
	for _, text := range []string{
		"MATCH (n) RETURN n LIMIT -1",
		"MATCH (n) RETURN n LIMIT 1.5",
		"MATCH (n) RETURN n LIMIT $n",
		"MATCH (n) RETURN n SKIP -2",
	} {
		_, err := Parse(text)
		var e *Error
		if !errors.As(err, &e) || e.Kind != KindUnsupported {
			t.Fatalf("%q: err = %v (want KindUnsupported)", text, err)
		}
	}
}

// TestParseStringEscapes: Cypher single/double-quoted strings share the
// escape set (\b \t \n \f \r \" \' \\, octal, \u+XXXX).
func TestParseStringEscapes(t *testing.T) {
	cases := []struct{ in, want string }{
		{`'a\tb'`, "a\tb"},
		{`'a\nb'`, "a\nb"},
		{`'it\'s'`, "it's"},
		{`"say \"hi\""`, `say "hi"`},
		{`'a\\b'`, `a\b`},
		{`'plain'`, "plain"},
	}
	for _, c := range cases {
		st := mustParse(t, "RETURN "+c.in)
		lit := st.Clauses[0].(*Return).Items[0].Expr
		if got := lit.(*Literal).Value; got != c.want {
			t.Fatalf("%s: got %q want %q", c.in, got, c.want)
		}
	}
}

// Both CALL forms parse: standalone, and mid-query as a reading clause. The
// grammar has supported both all along (Query.StandaloneCall and
// ReadingStatement.QueryCallSt); only the visitor refused them.
func TestParseCall(t *testing.T) {
	for _, q := range []string{
		`CALL triegraph.wcc({}) YIELD vid, component`,
		`CALL triegraph.wcc({}) YIELD vid, component RETURN vid, component`,
		`MATCH (p:Person) CALL triegraph.wcc({}) YIELD vid, component RETURN p, vid`,
		`CALL triegraph.bfs($src, {maxSupersteps: 50}) YIELD vid, distance AS d RETURN vid, d`,
	} {
		st, err := Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var found *Call
		for _, c := range st.Clauses {
			if call, ok := c.(*Call); ok {
				found = call
			}
		}
		if found == nil {
			t.Fatalf("%s: no Call clause in the statement", q)
		}
		if found.Name != "triegraph.wcc" && found.Name != "triegraph.bfs" {
			t.Errorf("%s: procedure name = %q", q, found.Name)
		}
	}
}

// YIELD is required. Without it the result shape is whatever the procedure
// happens to yield today, which a later column silently widens.
func TestParseCallRequiresYield(t *testing.T) {
	for _, q := range []string{
		`CALL triegraph.wcc({})`,
		`MATCH (n) CALL triegraph.wcc({}) RETURN n`,
	} {
		_, err := Parse(q)
		if err == nil {
			t.Errorf("%s: a CALL without YIELD was accepted", q)
			continue
		}
		if !strings.Contains(err.Error(), "YIELD") {
			t.Errorf("%s: err = %v, want it to name YIELD", q, err)
		}
	}
}

// YIELD * is refused for the same reason YIELD is required: expanding it here
// binds the columns as they are today.
func TestParseCallRefusesYieldStar(t *testing.T) {
	_, err := Parse(`CALL triegraph.wcc({}) YIELD *`)
	if err == nil {
		t.Fatal("YIELD * was accepted")
	}
	if !strings.Contains(err.Error(), "name the columns") {
		t.Errorf("err = %v, want it to say to name the columns", err)
	}
}

// An alias renames the yielded column, and an un-aliased item keys the row by
// its own name — Alias is never empty, so nothing downstream has to choose.
func TestParseCallYieldAlias(t *testing.T) {
	st, err := Parse(`CALL triegraph.bfs(1, {}) YIELD vid, distance AS hops RETURN vid, hops`)
	if err != nil {
		t.Fatal(err)
	}
	call := st.Clauses[0].(*Call)
	want := []YieldItem{{Name: "vid", Alias: "vid"}, {Name: "distance", Alias: "hops"}}
	if len(call.Yields) != len(want) {
		t.Fatalf("yields = %+v, want %+v", call.Yields, want)
	}
	for i, w := range want {
		if call.Yields[i] != w {
			t.Errorf("yield %d = %+v, want %+v", i, call.Yields[i], w)
		}
	}
	if len(call.Args) != 2 {
		t.Errorf("got %d args, want 2 (source and options map)", len(call.Args))
	}
}

// Deeply nested brackets are refused before the parser sees them.
//
// ANTLR's adaptive prediction degrades superlinearly on this shape and Parse
// compounds it by retrying in full-LL mode after an SLL syntax error:
// measured, 3,719 nested brackets take 3.9 s, 8,000 take 31 s, and 20,000
// take 6m19s. Parse is network-facing, so that is a denial of service, and
// no byte cap can bound a superlinear cost.
//
// This surfaced as a CI fuzz failure ("fuzzing process hung or terminated"),
// not as a crash, and it predates the CALL surface — the same input is just
// as slow on the commit before it.
func TestParseRefusesDeepNesting(t *testing.T) {
	q := "WITH 00WHERE A" + strings.Repeat("[", 3719) + "(0%%"

	start := time.Now()
	_, err := Parse(q)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("a 3,719-deep query was accepted")
	}
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindSyntax {
		t.Fatalf("err = %v (kind %v), want a syntax error", err, e)
	}
	if !strings.Contains(e.Msg, "nests brackets") {
		t.Errorf("msg %q should say what is wrong", e.Msg)
	}
	// The point is the SPEED of the refusal. Parsing this input takes
	// seconds; refusing it must not.
	if elapsed > time.Second {
		t.Errorf("refusing took %v — the guard ran after the parser, not before it", elapsed)
	}
}

// The limit is far above anything a person writes, and ordinary nesting is
// untouched.
func TestParseAcceptsOrdinaryNesting(t *testing.T) {
	q := "RETURN " + strings.Repeat("[", 20) + "1" + strings.Repeat("]", 20)
	if _, err := Parse(q); err != nil {
		t.Fatalf("20-deep nesting was refused: %v", err)
	}
}

// Brackets inside a string literal are not nesting. A query refused for the
// contents of its own text would be a very confusing error.
func TestParseIgnoresBracketsInStrings(t *testing.T) {
	q := "RETURN '" + strings.Repeat("[", 200) + "'"
	if _, err := Parse(q); err != nil {
		t.Fatalf("brackets inside a string literal were counted as nesting: %v", err)
	}
	// Including when the literal contains an escaped quote before them.
	q2 := `RETURN 'a\'` + strings.Repeat("[", 200) + `'`
	if _, err := Parse(q2); err != nil {
		t.Fatalf("an escaped quote broke the skip: %v", err)
	}
}

// An unterminated quote must not hide the brackets after it.
//
// REGRESSION: the first version of this guard skipped an unterminated
// literal to the end of the input, so `RETURN [[..[["[[..[[` counted only
// the brackets BEFORE the quote — sixty of them — passed the depth check,
// and then spent minutes in the parser. A fuzz run found it in 203 s.
func TestParseCountsBracketsAfterAnUnterminatedQuote(t *testing.T) {
	q := "RETURN " + strings.Repeat("[", 60) + `"` + strings.Repeat("[", 700)

	start := time.Now()
	_, err := Parse(q)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("the query was accepted")
	}
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindSyntax {
		t.Fatalf("err = %v, want a syntax error", err)
	}
	// The assertion is the SPEED, not which check refused it. The lexer
	// rejects the unterminated quote before the parser sees a token, which
	// is a perfectly good fast refusal; what must not happen is minutes of
	// prediction. An earlier version of this test demanded the depth message
	// specifically and so asserted the mechanism instead of the property.
	if elapsed > time.Second {
		t.Errorf("refusing took %v; the brackets after the quote reached the parser", elapsed)
	}
}

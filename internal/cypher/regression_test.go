package cypher

import (
	"errors"
	"strings"
	"testing"
)

// Regression tests for defects found in the 2026-08-23 review. Each test
// names the behaviour that was wrong, not the fix.

// B6: `SET x = 1` is valid Cypher. The grammar's setItem has two
// alternatives that both match it (propertyExpression accepts a bare atom),
// ANTLR resolves to the first, and the visitor must cope rather than
// asserting its way into a panic.
func TestSetBareVariableIsSetVar(t *testing.T) {
	st := mustParse(t, "MATCH (n) SET x = 1 RETURN n")
	var set *Set
	for _, c := range st.Clauses {
		if s, ok := c.(*Set); ok {
			set = s
		}
	}
	if set == nil {
		t.Fatalf("no SET clause in %#v", st.Clauses)
	}
	if len(set.Items) != 1 {
		t.Fatalf("want 1 set item, got %d", len(set.Items))
	}
	it := set.Items[0]
	if it.Kind != SetVar {
		t.Fatalf("kind = %v, want SetVar", it.Kind)
	}
	if it.Var != "x" {
		t.Fatalf("var = %q, want x", it.Var)
	}
	if it.Add {
		t.Fatal("`=` must not set Add")
	}
}

// B6 (cont.): `SET n.prop = 1` must still lower to SetProp.
func TestSetPropertyStillLowersToSetProp(t *testing.T) {
	st := mustParse(t, "MATCH (n) SET n.age = 1 RETURN n")
	set := st.Clauses[1].(*Set)
	it := set.Items[0]
	if it.Kind != SetProp {
		t.Fatalf("kind = %v, want SetProp", it.Kind)
	}
	if it.Prop == nil || it.Prop.Prop != "age" {
		t.Fatalf("prop = %#v", it.Prop)
	}
	if v := asVar(t, it.Prop.Base); v != "n" {
		t.Fatalf("prop base = %q, want n", v)
	}
}

// C3: `xs[..2]` is an open-start slice. The single child expression sits
// after the `..` token, so a positional read puts it in the wrong bound.
func TestSliceOpenStart(t *testing.T) {
	st := mustParse(t, "RETURN xs[..2]")
	s := st.Clauses[0].(*Return).Items[0].Expr.(*Slice)
	if s.From != nil {
		t.Errorf("From = %#v, want nil for xs[..2]", s.From)
	}
	if s.To == nil {
		t.Fatal("To = nil, want literal 2")
	}
	if got := asLiteral(t, s.To); got != int64(2) {
		t.Errorf("To = %v, want 2", got)
	}
}

func TestSliceOpenEnd(t *testing.T) {
	st := mustParse(t, "RETURN xs[2..]")
	s := st.Clauses[0].(*Return).Items[0].Expr.(*Slice)
	if s.To != nil {
		t.Errorf("To = %#v, want nil for xs[2..]", s.To)
	}
	if s.From == nil {
		t.Fatal("From = nil, want literal 2")
	}
	if got := asLiteral(t, s.From); got != int64(2) {
		t.Errorf("From = %v, want 2", got)
	}
}

func TestSliceBothBounds(t *testing.T) {
	st := mustParse(t, "RETURN xs[1..3]")
	s := st.Clauses[0].(*Return).Items[0].Expr.(*Slice)
	if s.From == nil || s.To == nil {
		t.Fatalf("From = %#v To = %#v, want both bound", s.From, s.To)
	}
	if asLiteral(t, s.From) != int64(1) || asLiteral(t, s.To) != int64(3) {
		t.Errorf("bounds = %v..%v, want 1..3", asLiteral(t, s.From), asLiteral(t, s.To))
	}
}

// C4: `^` is right-associative in Cypher, so 2^3^2 is 2^(3^2), not (2^3)^2.
func TestPowerIsRightAssociative(t *testing.T) {
	st := mustParse(t, "RETURN 2^3^2")
	e := st.Clauses[0].(*Return).Items[0].Expr.(*Binary)
	if e.Op != "^" {
		t.Fatalf("op = %q", e.Op)
	}
	if got := asLiteral(t, e.L); got != int64(2) {
		t.Errorf("left operand = %v, want literal 2 (left-nested means left-assoc)", got)
	}
	r, ok := e.R.(*Binary)
	if !ok {
		t.Fatalf("right operand = %T, want *Binary", e.R)
	}
	if asLiteral(t, r.L) != int64(3) || asLiteral(t, r.R) != int64(2) {
		t.Errorf("right subtree = %v^%v, want 3^2", asLiteral(t, r.L), asLiteral(t, r.R))
	}
}

// C5: openCypher chained comparisons are conjunctive — `a < b < c` means
// `a < b AND b < c`, not `(a < b) < c`.
func TestChainedComparisonIsConjunctive(t *testing.T) {
	st := mustParse(t, "MATCH (n) WHERE 1 < n.x < 3 RETURN n")
	m := st.Clauses[0].(*Match)
	and, ok := m.Where.(*Binary)
	if !ok {
		t.Fatalf("where = %T, want *Binary(AND)", m.Where)
	}
	if and.Op != "AND" {
		t.Fatalf("op = %q, want AND", and.Op)
	}
	l, ok := and.L.(*Comparison)
	if !ok {
		t.Fatalf("left = %T, want *Comparison", and.L)
	}
	r, ok := and.R.(*Comparison)
	if !ok {
		t.Fatalf("right = %T, want *Comparison", and.R)
	}
	// Both comparisons must share the middle operand: 1 < n.x AND n.x < 3.
	if asLiteral(t, l.L) != int64(1) {
		t.Errorf("left comparison lhs = %v, want 1", asLiteral(t, l.L))
	}
	if l.R != r.L {
		t.Errorf("middle operand not shared: %#v vs %#v", l.R, r.L)
	}
	if asLiteral(t, r.R) != int64(3) {
		t.Errorf("right comparison rhs = %v, want 3", asLiteral(t, r.R))
	}
}

// A single comparison must not gain a spurious AND wrapper.
func TestSingleComparisonUnchanged(t *testing.T) {
	st := mustParse(t, "MATCH (n) WHERE n.x > 3 RETURN n")
	m := st.Clauses[0].(*Match)
	if _, ok := m.Where.(*Comparison); !ok {
		t.Fatalf("where = %T, want *Comparison", m.Where)
	}
}

// C6: repeated ON CREATE / ON MATCH actions accumulate; they must not
// overwrite one another.
func TestMergeActionsAccumulate(t *testing.T) {
	st := mustParse(t, "MERGE (n:X) ON CREATE SET n.a = 1 ON CREATE SET n.b = 2 "+
		"ON MATCH SET n.c = 3 ON MATCH SET n.d = 4 RETURN n")
	m := st.Clauses[0].(*Merge)
	if len(m.OnCreate) != 2 {
		t.Errorf("OnCreate = %d items, want 2", len(m.OnCreate))
	}
	if len(m.OnMatch) != 2 {
		t.Errorf("OnMatch = %d items, want 2", len(m.OnMatch))
	}
}

// C7: an integer literal that does not fit in int64 must be rejected, not
// silently saturated to math.MaxInt64.
func TestOutOfRangeIntegerLiteralRejected(t *testing.T) {
	_, err := Parse("RETURN 99999999999999999999")
	if err == nil {
		t.Fatal("want an error for an out-of-range integer literal, got nil")
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error = %T, want *cypher.Error", err)
	}
	if !strings.Contains(strings.ToLower(e.Msg), "range") {
		t.Errorf("message = %q, want it to mention the range", e.Msg)
	}
}

func TestInRangeIntegerLiteralAccepted(t *testing.T) {
	st := mustParse(t, "RETURN 9223372036854775807")
	if got := asLiteral(t, st.Clauses[0].(*Return).Items[0].Expr); got != int64(9223372036854775807) {
		t.Fatalf("value = %v", got)
	}
}

// B5: a directed pattern and an undirected one need different plans, so
// they must not share a plan-cache key.
func TestNormalizeDistinguishesRelationshipDirection(t *testing.T) {
	keys := map[uint64]string{}
	for _, q := range []string{
		"MATCH (x)-[r]->(y) RETURN x",
		"MATCH (x)<-[r]-(y) RETURN x",
		"MATCH (x)-[r]-(y) RETURN x",
	} {
		k, _ := Normalize(mustParse(t, q))
		if prev, dup := keys[k]; dup {
			t.Errorf("key collision: %q and %q both hash to %x", prev, q, k)
		}
		keys[k] = q
	}
}

// C8: the canonical form is built by concatenation, so every
// variable-length token needs a boundary the reader can recover.
func TestNormalizeProjectionItemBoundaries(t *testing.T) {
	pairs := [][2]string{
		{"RETURN a AS x, Vb", "RETURN a AS xV, b"},
		{"RETURN a, bc", "RETURN ab, c"},
		{"MATCH (n:A:BC) RETURN n", "MATCH (n:AB:C) RETURN n"},
		{"MATCH (n) RETURN n ORDER BY n.a, n.bc", "MATCH (n) RETURN n ORDER BY n.ab, n.c"},
	}
	for _, p := range pairs {
		ka, _ := Normalize(mustParse(t, p[0]))
		kb, _ := Normalize(mustParse(t, p[1]))
		if ka == kb {
			t.Errorf("key collision: %q and %q both hash to %x", p[0], p[1], ka)
		}
	}
}

// C9: a node type the encoder does not know contributes zero bytes to the
// hash, which silently collides two different queries. Failing loudly is
// the only safe behaviour for a cache key.
type unregisteredExpr struct{}

func (*unregisteredExpr) expr() {}

func TestNormalizePanicsOnUnhandledExpr(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("want a panic for an unhandled Expr, got none")
		}
		if !strings.Contains(strings.ToLower(getPanicText(r)), "unregisteredexpr") {
			t.Errorf("panic = %v, want it to name the offending type", r)
		}
	}()
	st := &Statement{Clauses: []Clause{&Return{Items: []ReturnItem{{Expr: &unregisteredExpr{}}}}}}
	Normalize(st)
}

type unregisteredClause struct{}

func (*unregisteredClause) clause() {}

func TestNormalizePanicsOnUnhandledClause(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("want a panic for an unhandled Clause, got none")
		}
	}()
	Normalize(&Statement{Clauses: []Clause{&unregisteredClause{}}})
}

func getPanicText(r any) string {
	if s, ok := r.(string); ok {
		return s
	}
	if e, ok := r.(error); ok {
		return e.Error()
	}
	return ""
}

// D11: Normalize must not mutate the Statement it is given — the same
// parsed query normalizes identically however many times it is called.
func TestNormalizeIsIdempotent(t *testing.T) {
	st := mustParse(t, "MATCH (n:Person {name: 'Alice'}) WHERE n.age > 30 RETURN n")
	k1, p1 := Normalize(st)
	k2, p2 := Normalize(st)
	if k1 != k2 {
		t.Errorf("keys differ across calls: %x vs %x", k1, k2)
	}
	if len(p1) != len(p2) {
		t.Fatalf("params differ across calls: %v vs %v", p1, p2)
	}
	for k, v := range p1 {
		if p2[k] != v {
			t.Errorf("param %s = %v then %v", k, v, p2[k])
		}
	}
}

// D11: `RETURN *` has exactly one representation — a *Star expression.
func TestReturnStarIsStarExpr(t *testing.T) {
	st := mustParse(t, "MATCH (n) RETURN *")
	ret := st.Clauses[1].(*Return)
	if len(ret.Items) != 1 {
		t.Fatalf("items = %d", len(ret.Items))
	}
	if ret.Items[0].Expr == nil {
		t.Fatal("Expr = nil; RETURN * must be carried as *Star")
	}
	if _, ok := ret.Items[0].Expr.(*Star); !ok {
		t.Fatalf("Expr = %T, want *Star", ret.Items[0].Expr)
	}
}

// A WITH with no WHERE is still a With clause, not a Return.
func TestWithoutWhereIsStillWith(t *testing.T) {
	st := mustParse(t, "MATCH (n) WITH n RETURN n")
	found := false
	for _, c := range st.Clauses {
		if _, ok := c.(*With); ok {
			found = true
		}
	}
	if !found {
		t.Fatalf("no With clause in %#v", st.Clauses)
	}
}

// Parse must not panic on any input: it is the network-facing entry point.
func TestParseNeverPanics(t *testing.T) {
	for _, q := range []string{
		"", " ", "MATCH", "RETURN", "SET x = 1", "MATCH (n) SET n = {a: 1}",
		"MATCH (n) SET n += {a: 1}", "RETURN []", "RETURN {}", "RETURN xs[..]",
		"MATCH (n) WHERE n:A RETURN *", "MERGE (n)", "RETURN 1 < 2 < 3 < 4",
		"RETURN ((((1))))", "UNWIND [1,2] AS x RETURN x", "RETURN -(-1)",
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("Parse(%q) panicked: %v", q, r)
				}
			}()
			_, _ = Parse(q)
		}()
	}
}

// D11: `MATCH (a), (b)` is ONE pattern with TWO parts, per the grammar
// (`pattern : patternPart (COMMA patternPart)*`). Wrapping each part in its
// own Pattern made Pattern.Parts dead structure that was always length 1.
func TestCommaSeparatedPatternPartsShareOnePattern(t *testing.T) {
	st := mustParse(t, "MATCH (a), (b)-[:R]->(c) RETURN a")
	m := st.Clauses[0].(*Match)
	if len(m.Patterns) != 1 {
		t.Fatalf("Patterns = %d, want 1", len(m.Patterns))
	}
	parts := m.Patterns[0].Parts
	if len(parts) != 2 {
		t.Fatalf("Parts = %d, want 2", len(parts))
	}
	if parts[0].Nodes[0].Variable != "a" {
		t.Errorf("first part = %q, want a", parts[0].Nodes[0].Variable)
	}
	if len(parts[1].Rels) != 1 || parts[1].Nodes[1].Variable != "c" {
		t.Errorf("second part = %#v", parts[1])
	}
}

func TestCreateCommaSeparatedPatternParts(t *testing.T) {
	st := mustParse(t, "CREATE (a), (b) RETURN a")
	c := st.Clauses[0].(*Create)
	if len(c.Patterns) != 1 || len(c.Patterns[0].Parts) != 2 {
		t.Fatalf("Patterns = %d with Parts = %v", len(c.Patterns), c.Patterns)
	}
}

// D11: two patterns that differ only in how their parts group must not
// share a plan-cache key.
func TestNormalizeSeparatesPatternParts(t *testing.T) {
	ka, _ := Normalize(mustParse(t, "MATCH (a), (bc) RETURN a"))
	kb, _ := Normalize(mustParse(t, "MATCH (ab), (c) RETURN a"))
	if ka == kb {
		t.Errorf("distinct patterns share key %x", ka)
	}
}

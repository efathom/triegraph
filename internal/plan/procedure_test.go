package plan

import (
	"strings"
	"testing"
)

// Every plan-time error a CALL can produce, each asserted to NAME the thing
// that is wrong. "invalid procedure call" is not diagnosable; the point of
// validating at plan time rather than at execution is that the message
// arrives before any work happens and says what to change.
func TestProcedureValidation(t *testing.T) {
	for _, c := range []struct {
		q, want string
	}{
		{`CALL triegraph.nosuch({}) YIELD vid RETURN vid`, "triegraph.wcc"},
		{`CALL triegraph.wcc({}, {}) YIELD vid RETURN vid`, "argument"},
		{`CALL triegraph.wcc() YIELD vid RETURN vid`, "argument"},
		{`CALL triegraph.wcc({}) YIELD vid, nosuch RETURN vid`, "nosuch"},
		{`CALL triegraph.wcc({badKey: 1}) YIELD vid RETURN vid`, "badKey"},
		{`CALL triegraph.wcc({}) YIELD vid, vid RETURN vid`, "twice"},
		{`MATCH (p) CALL triegraph.bfs(id(p), {}) YIELD vid RETURN vid`, `"p"`},
	} {
		err := buildErr(t, c.q)
		if err == nil {
			t.Errorf("%s: planned without error", c.q)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s:\n  err  = %v\n  want it to name %s", c.q, err, c.want)
		}
	}
}

// The bound-variable rule catches a variable nested inside a call, not just
// one at the top level: id(p) is a FuncCall whose argument is the variable,
// and that is the shape someone actually writes.
func TestProcedureRefusesNestedBoundVariable(t *testing.T) {
	for _, q := range []string{
		`MATCH (p) CALL triegraph.bfs(id(p), {}) YIELD vid RETURN vid`,
		`MATCH (p) CALL triegraph.bfs(p.n, {}) YIELD vid RETURN vid`,
		`MATCH (p) CALL triegraph.bfs(1, {maxSupersteps: p.n}) YIELD vid RETURN vid`,
	} {
		err := buildErr(t, q)
		if err == nil {
			t.Errorf("%s: planned without error", q)
			continue
		}
		if !strings.Contains(err.Error(), "literals or parameters") {
			t.Errorf("%s: err = %v, want it to say what is allowed instead", q, err)
		}
	}
}

// A parameter is fine — it is bound at execution, not per row.
func TestProcedureAcceptsAParameter(t *testing.T) {
	if err := buildErr(t, `CALL triegraph.bfs($src, {}) YIELD vid, distance RETURN vid`); err != nil {
		t.Fatalf("a parameter argument was refused: %v", err)
	}
}

// A CALL after a MATCH is a product, not a per-row invocation: arguments
// cannot reference bound variables, so the procedure's rows never depend on
// the input's.
func TestCallAfterMatchIsAProduct(t *testing.T) {
	n := mustBuild(t, `MATCH (p:Person) CALL triegraph.wcc({}) YIELD vid, component RETURN p, vid`, "Person")
	got := Explain(n)
	if !strings.Contains(got, "Product") {
		t.Errorf("plan has no Product:\n%s", got)
	}
}

// EXPLAIN names the procedure, its columns under the names the query will see,
// and carries the estimate.
func TestExplainShowsTheProcedure(t *testing.T) {
	n := mustBuild(t, `CALL triegraph.wcc({}) YIELD vid, component AS c RETURN vid, c`)
	got := Explain(n)
	for _, want := range []string{"Procedure(triegraph.wcc)", "yields vid, c", "rows="} {
		if !strings.Contains(got, want) {
			t.Errorf("EXPLAIN missing %q:\n%s", want, got)
		}
	}
}

func mustBuild(t *testing.T, q string, names ...string) Node {
	t.Helper()
	st := mustParse(t, q)
	n, err := Build(st, testCatalog(t, names...), StaticStats{})
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

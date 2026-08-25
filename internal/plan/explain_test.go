package plan

import (
	"strings"
	"testing"
)

// The M1 exit gate is asserted through EXPLAIN: a cyclic pattern must show
// LTJBind (plan §4.9).
func TestExplainShowsLTJBindOnCyclicPattern(t *testing.T) {
	st := mustParse(t,
		"MATCH (a:Person)-[:IS_LOCATED_IN]->(b:Person)-[:IS_LOCATED_IN]->(c:Person)"+
			"-[:IS_LOCATED_IN]->(a) RETURN a")
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN"), skewStats())
	if err != nil {
		t.Fatal(err)
	}
	out := Explain(n)
	if !strings.Contains(out, "LTJIntersect") {
		t.Errorf("EXPLAIN did not mention LTJIntersect:\n%s", out)
	}
}

func TestExplainIsIndentedTree(t *testing.T) {
	n := planFor(t, "MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) RETURN p")
	out := Explain(n)
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) < 3 {
		t.Fatalf("EXPLAIN produced %d lines:\n%s", len(lines), out)
	}
	if strings.HasPrefix(lines[0], " ") {
		t.Error("root line is indented")
	}
	if !strings.HasPrefix(lines[1], "  ") {
		t.Error("child line is not indented under its parent")
	}
	if !strings.Contains(out, "rows=") {
		t.Error("EXPLAIN omits cardinality estimates")
	}
}

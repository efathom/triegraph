package plan

import (
	"strings"
	"testing"

	"triegraph/internal/cypher"
)

func mustParse(t *testing.T, q string) *cypher.Statement {
	t.Helper()
	st, err := cypher.Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	return st
}

func patternOf(t *testing.T, q string, names ...string) *Pattern {
	t.Helper()
	st := mustParse(t, q)
	m := st.Clauses[0].(*cypher.Match)
	p, err := PatternGraph(m, testCatalog(t, names...))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPatternGraphLinearChain(t *testing.T) {
	p := patternOf(t, "MATCH (a)-[:R]->(b)-[:R]->(c) RETURN a", "R")
	if len(p.Vars) != 3 {
		t.Fatalf("vars = %v, want 3", p.Vars)
	}
	if len(p.Edges) != 2 {
		t.Fatalf("edges = %d, want 2", len(p.Edges))
	}
	// A linear chain has no cyclic SCC, so it must not route to WCOJ.
	for _, scc := range p.SCCs() {
		if p.IsCyclic(scc) {
			t.Errorf("linear chain produced a cyclic SCC: %v", scc)
		}
	}
}

func TestPatternGraphTriangleIsCyclic(t *testing.T) {
	p := patternOf(t, "MATCH (a)-[:R]->(b)-[:R]->(c)-[:R]->(a) RETURN a", "R")
	cyclic := false
	for _, scc := range p.SCCs() {
		if p.IsCyclic(scc) {
			cyclic = true
			if len(scc) != 3 {
				t.Errorf("cyclic SCC = %v, want all three vars", scc)
			}
		}
	}
	if !cyclic {
		t.Error("triangle did not produce a cyclic SCC — it would not route to LTJBind")
	}
}

// An undirected relationship contributes both arcs, so (a)-[]-(b)-[]-(a)
// is cyclic even though neither arc alone closes a loop.
func TestPatternGraphUndirectedContributesBothArcs(t *testing.T) {
	p := patternOf(t, "MATCH (a)-[:R]-(b) RETURN a", "R")
	if len(p.Arcs) != 2 {
		t.Errorf("arcs = %v, want both directions", p.Arcs)
	}
}

// An anonymous node keeps its label. Dropping it because the node has no
// variable turns `(:Person)` into "any vertex" and over-matches.
func TestPatternGraphKeepsAnonymousNodeLabels(t *testing.T) {
	p := patternOf(t, "MATCH (a)-[:R]->(:Person) RETURN a", "R", "Person")
	found := false
	for v, labels := range p.Labels {
		if strings.HasPrefix(v, "$anon") && len(labels) == 1 {
			found = true
		}
	}
	if !found {
		t.Errorf("anonymous node lost its label; labels = %v", p.Labels)
	}
}

// Every label of a multi-label node has to survive, not just the first.
func TestPatternGraphKeepsEveryLabel(t *testing.T) {
	p := patternOf(t, "MATCH (a:Person:Admin) RETURN a", "Person", "Admin")
	if got := p.Labels["a"]; len(got) != 2 {
		t.Errorf("labels for a = %v, want both", got)
	}
}

// `(n {k: v})` is sugar for a WHERE, and must be planned as one.
func TestPatternGraphLiftsInlineProperties(t *testing.T) {
	p := patternOf(t, "MATCH (a:Person {name: 'x'}) RETURN a", "Person", "name")
	if len(p.Props) != 1 {
		t.Fatalf("inline property map produced %d predicates, want 1", len(p.Props))
	}
}

func TestBuildProducesProjectOverScan(t *testing.T) {
	st := mustParse(t, "MATCH (a:Person) RETURN a")
	n, err := Build(st, testCatalog(t, "Person"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := n.(*ProjectOp)
	if !ok {
		t.Fatalf("root = %T, want *ProjectOp", n)
	}
	if _, ok := p.children()[0].(*Scan); !ok {
		t.Fatalf("child = %T, want *Scan", p.children()[0])
	}
}

func TestBuildRejectsUnknownLabel(t *testing.T) {
	st := mustParse(t, "MATCH (a:NoSuchLabel) RETURN a")
	if _, err := Build(st, testCatalog(t), StaticStats{}); err == nil {
		t.Fatal("unknown label accepted; want an error naming it")
	}
}

// Variable-length patterns are M1 surface but have no operator yet, so the
// planner must refuse them explicitly rather than silently dropping the range.
func TestBuildRejectsVariableLengthForNow(t *testing.T) {
	st := mustParse(t, "MATCH (a)-[:R*1..3]->(b) RETURN a")
	if _, err := Build(st, testCatalog(t, "R"), StaticStats{}); err == nil {
		t.Fatal("variable-length pattern accepted; want an explicit unsupported error")
	}
}

// A relationship variable bound by an expansion plans: the expansion
// carries it, and it counts as bound for what follows.
func TestBuildBindsARelationshipVariableOnAnExpand(t *testing.T) {
	st := mustParse(t, "MATCH (a:Person)-[r:R]->(b:Person) WHERE r.since = 1 RETURN r")
	n, err := Build(st, testCatalog(t, "Person", "R"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	var walk func(Node)
	walk = func(x Node) {
		if x == nil {
			return
		}
		if e, ok := x.(*ExpandOp); ok && e.Rel == "r" {
			found = true
		}
		for _, c := range x.children() {
			walk(c)
		}
	}
	walk(n)
	if !found {
		t.Fatalf("no expansion binds r:\n%s", Explain(n))
	}
}

// An intersection binds a vertex from several adjacencies at once and
// carries no edge identity, so a relationship variable on one of its legs
// is refused by name rather than bound to null.
func TestBuildRejectsARelationshipVariableOnAnIntersection(t *testing.T) {
	st := mustParse(t, "MATCH (a:Person)-[:R]->(b:Person)-[:R]->(c:Person)-[r:R]->(a) RETURN r")
	_, err := Build(st, testCatalog(t, "Person", "R"), StaticStats{})
	if err == nil || !strings.Contains(err.Error(), "relationship variable \"r\"") {
		t.Fatalf("err = %v, want an explicit relationship-variable error", err)
	}
}

// Build must not consume the statement: planning the same AST twice has to
// produce the same plan, or an EXPLAIN followed by a RUN would diverge.
func TestBuildIsRepeatable(t *testing.T) {
	st := mustParse(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE c.name = 'UK' RETURN p")
	cat := testCatalog(t, "Person", "Country", "IS_LOCATED_IN", "name")
	first, err := Build(st, cat, skewStats())
	if err != nil {
		t.Fatal(err)
	}
	second, err := Build(st, cat, skewStats())
	if err != nil {
		t.Fatal(err)
	}
	if a, b := Explain(first), Explain(second); a != b {
		t.Errorf("planning the same statement twice diverged:\nfirst:\n%s\nsecond:\n%s", a, b)
	}
}

func testCatalog(t *testing.T, names ...string) *fakeCatalog {
	t.Helper()
	c := &fakeCatalog{ids: map[string]uint16{}, names: map[uint16]string{}}
	for i, n := range names {
		id := uint16(i + 1)
		c.ids[n] = id
		c.names[id] = n
	}
	return c
}

type fakeCatalog struct {
	ids   map[string]uint16
	names map[uint16]string
}

func (c *fakeCatalog) LabelID(n string) (uint16, bool)    { id, ok := c.ids[n]; return id, ok }
func (c *fakeCatalog) EdgeTypeID(n string) (uint16, bool) { id, ok := c.ids[n]; return id, ok }
func (c *fakeCatalog) PropID(n string) (uint16, bool)     { id, ok := c.ids[n]; return id, ok }
func (c *fakeCatalog) LabelName(id uint16) string         { return c.names[id] }
func (c *fakeCatalog) EdgeTypeName(id uint16) string      { return c.names[id] }
func (c *fakeCatalog) PropName(id uint16) string          { return c.names[id] }

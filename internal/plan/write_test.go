package plan

import (
	"strings"
	"testing"
)

func findNode[T Node](n Node) (T, bool) {
	var zero T
	if n == nil {
		return zero, false
	}
	if t, ok := n.(T); ok {
		return t, true
	}
	for _, c := range n.children() {
		if t, ok := findNode[T](c); ok {
			return t, true
		}
	}
	return zero, false
}

// A write that follows a read materialises the read first, so the
// statement cannot re-read its own writes mid-scan.
func TestACreateAfterAMatchIsEager(t *testing.T) {
	st := mustParse(t, "MATCH (n:Person) CREATE (:Person)")
	n, err := Build(st, testCatalog(t, "Person"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := findNode[*CreateOp](n)
	if !ok {
		t.Fatalf("no CreateOp:\n%s", Explain(n))
	}
	if _, ok := c.Input.(*EagerOp); !ok {
		t.Fatalf("CreateOp input is %T, want *EagerOp:\n%s", c.Input, Explain(n))
	}
}

// A statement that reads nothing before writing needs no Eager.
func TestALeadingCreateIsNotEager(t *testing.T) {
	n, err := Build(mustParse(t, "CREATE (a:Person)-[:KNOWS]->(b:Person)"), testCatalog(t), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := findNode[*EagerOp](n); ok {
		t.Fatalf("unexpected Eager:\n%s", Explain(n))
	}
	c, ok := findNode[*CreateOp](n)
	if !ok || len(c.Nodes) != 2 || len(c.Rels) != 1 {
		t.Fatalf("plan:\n%s", Explain(n))
	}
}

// Write clauses name labels, types and properties that may not exist
// yet; they are registered when the statement runs, so planning must not
// look them up.
func TestCreatePlansUnknownNames(t *testing.T) {
	if _, err := Build(mustParse(t, "CREATE (:Brand {name:'x'})-[:SELLS]->(:Product)"),
		testCatalog(t), StaticStats{}); err != nil {
		t.Fatal(err)
	}
}

func TestCreateRefusesWhatNeo4jRefuses(t *testing.T) {
	for q, want := range map[string]string{
		"CREATE (a)-[:R]-(b)":                "directed",
		"CREATE (a)-[:R|S]->(b)":             "exactly one type",
		"CREATE (a)-[]->(b)":                 "exactly one type",
		"MATCH (a:Person) CREATE (a:Person)": "already bound",
		"CREATE (a), (a:Person)":             "already bound",
	} {
		_, err := Build(mustParse(t, q), testCatalog(t, "Person", "R", "S"), StaticStats{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one containing %q", q, err, want)
		}
	}
}

// A read after a write in one statement runs after the write has
// finished: the write's rows are materialised before the read starts.
func TestAReadAfterAWriteIsEager(t *testing.T) {
	n, err := Build(mustParse(t, "CREATE (:P) WITH 1 AS x MATCH (n:P) RETURN count(n)"),
		testCatalog(t, "P"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	e, ok := findNode[*EagerOp](n)
	if !ok {
		t.Fatalf("no Eager:\n%s", Explain(n))
	}
	if _, ok := findNode[*CreateOp](e); !ok {
		t.Fatalf("the Eager is not above the CREATE:\n%s", Explain(n))
	}
}

// An Eager goes before a clause that reads a property or a label after one
// that changed some, and nowhere else: a read of nothing a write changed
// streams, and so does everything in a statement that does not write.
func TestAnEagerIsPlacedOnlyWhereAClauseDependsOnAWrite(t *testing.T) {
	for q, want := range map[string]int{
		// One before the first write, which follows a read.
		"MATCH (a:P) SET a.v = 1 SET a.w = a.v":                    2,
		"MATCH (a:P) SET a.v = 1 RETURN a.v":                       2,
		"MATCH (a:P) SET a.v = 1 WITH a WHERE a:P RETURN a":        2,
		"MATCH (a:P) SET a.v = 1 WITH a ORDER BY a.v RETURN a":     2,
		"MATCH (a:P) DELETE a CREATE (:P {v: 1})":                  2,
		"MATCH (a:P) CREATE (:P) DETACH DELETE a":                  2,
		"MATCH (a:P) SET a.v = 1 SET a.w = a.v SET a.x = a.w":      3,
		"MATCH (a:P) SET a.v = 1 RETURN a":                         1,
		"MATCH (a:P) SET a.v = 1 RETURN count(*)":                  1,
		"MATCH (a:P) SET a.v = 1 WITH a AS b CREATE (:P {v: 1})":   1,
		"MATCH (a:P) CREATE (:P {v: a.v}) RETURN a.v":              1,
		"UNWIND [1, 2] AS x CREATE (a:P {v: x}) RETURN a.v":        0,
		"MATCH (a:P) WHERE a.v > 1 WITH a.v AS v, a RETURN v, a.w": 0,
		"MATCH (a:P) WITH a WHERE a:P MATCH (b:P) RETURN a.v, b.v": 0,
	} {
		n, err := Build(mustParse(t, q), testCatalog(t, "P"), StaticStats{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := strings.Count(Explain(n), "Eager"); got != want {
			t.Errorf("%s: %d Eagers, want %d:\n%s", q, got, want, Explain(n))
		}
	}
}

// SET, REMOVE and DELETE after a read are writes like CREATE: the read is
// materialised first, and a statement ending in one returns no rows.
func TestSetRemoveAndDeleteAfterAMatchAreEager(t *testing.T) {
	for q, want := range map[string]func(Node) (Node, bool){
		"MATCH (n:C) SET n.x = n.x + 1": func(n Node) (Node, bool) {
			s, ok := findNode[*SetOp](n)
			return s.Input, ok
		},
		"MATCH (n:C) REMOVE n:C": func(n Node) (Node, bool) {
			s, ok := findNode[*RemoveOp](n)
			return s.Input, ok
		},
		"MATCH (n:C) DETACH DELETE n": func(n Node) (Node, bool) {
			s, ok := findNode[*DeleteOp](n)
			return s.Input, ok
		},
	} {
		n, err := Build(mustParse(t, q), testCatalog(t, "C"), StaticStats{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		in, ok := want(n)
		if !ok {
			t.Fatalf("%s: no write operator:\n%s", q, Explain(n))
		}
		if _, ok := in.(*EagerOp); !ok {
			t.Fatalf("%s: write input is %T, want *EagerOp:\n%s", q, in, Explain(n))
		}
		if _, ok := n.(*EmptyResultOp); !ok {
			t.Fatalf("%s: root is %T, want *EmptyResultOp", q, n)
		}
	}
}

func TestWriteClausesRefuseWhatTheyCannotDo(t *testing.T) {
	for q, want := range map[string]string{
		"MATCH ()-[r:R]->() SET r:L":    "relationship",
		"MATCH ()-[r:R]->() REMOVE r:L": "relationship",
		"MATCH (n:C) SET m.x = 1":       "not defined",
		"MATCH (n:C) DELETE m":          "not defined",
		"MATCH (n:C) REMOVE m:C":        "not defined",
	} {
		_, err := Build(mustParse(t, q), testCatalog(t, "C", "R"), StaticStats{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one containing %q", q, err, want)
		}
	}
}

// Relationship properties are writable.
func TestRelationshipPropertyWritesPlan(t *testing.T) {
	for _, q := range []string{
		"MATCH ()-[r:R]->() SET r.w = 1",
		"MATCH ()-[r:R]->() SET r = {w: 1}",
		"MATCH ()-[r:R]->() SET r += {w: 1}",
		"MATCH ()-[r:R]->() REMOVE r.w",
	} {
		if _, err := Build(mustParse(t, q), testCatalog(t, "R"), StaticStats{}); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// MERGE keeps names: one it creates may be new, and is registered when
// the statement runs.
func TestMergePlansUnknownNames(t *testing.T) {
	for _, q := range []string{
		"MERGE (n:Brand {name: 'x'}) ON CREATE SET n.fresh = 1 ON MATCH SET n:Seen",
		"MERGE (a:Brand)-[r:SELLS {since: 1}]->(b:Product) ON CREATE SET r.w = 1",
	} {
		if _, err := Build(mustParse(t, q), testCatalog(t), StaticStats{}); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// MERGE reads and writes: after a read its input is materialised, and a
// statement that ends in it returns no rows.
func TestAMergeAfterAMatchIsEager(t *testing.T) {
	n, err := Build(mustParse(t, "MATCH (a:Person) MERGE (a)-[:KNOWS]->(:Person {k: a.k})"),
		testCatalog(t, "Person", "KNOWS"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	m, ok := findNode[*MergeOp](n)
	if !ok {
		t.Fatalf("no MergeOp:\n%s", Explain(n))
	}
	if _, ok := m.Input.(*EagerOp); !ok {
		t.Fatalf("MergeOp input is %T, want *EagerOp:\n%s", m.Input, Explain(n))
	}
	if _, ok := n.(*EmptyResultOp); !ok {
		t.Fatalf("root is %T, want *EmptyResultOp:\n%s", n, Explain(n))
	}
	// A read after a MERGE sees what it wrote.
	n, err = Build(mustParse(t, "MERGE (a:Person {k: 1}) WITH a MATCH (b:Person) RETURN count(b)"),
		testCatalog(t, "Person"), StaticStats{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := findNode[*EagerOp](n); !ok {
		t.Fatalf("no Eager between the MERGE and the MATCH:\n%s", Explain(n))
	}
}

func TestMergeRefusesWhatNeo4jRefuses(t *testing.T) {
	for q, want := range map[string]string{
		"MATCH (a:Person) MERGE (a)":                       "already bound",
		"MATCH (a:Person) MERGE (a:Person {k: 1})":         "already bound",
		"MATCH (a:Person) MERGE (a:Person)-[:R]->(b)":      "already bound",
		"MATCH ()-[r:R]->() MERGE (a)-[r:R]->(b)":          "already bound",
		"MERGE (a)-[:R]->(b)-[:R]->(c)":                    "more than one relationship",
		"MERGE (a)-[:R*1..2]->(b)":                         "variable-length",
		"MERGE (a)-[]->(b)":                                "exactly one type",
		"MERGE (a)-[:R|S]->(b)":                            "exactly one type",
		"MERGE p = (a)-[:R]->(b)":                          "named path",
		"MERGE (a)-[:R]->(a:Person)":                       "already bound",
		"MERGE (a:Person) ON CREATE SET b.x = 1":           "not defined",
		"MERGE (a:Person) ON MATCH SET b.x = 1":            "not defined",
		"MERGE (a)-[r:R]->(b) ON MATCH SET r:Person":       "labels belong to nodes",
		"MERGE (a:Person) ON CREATE SET a = a":             "map literal",
		"MATCH (a:Person) MERGE (a)-[:R]->(b) MERGE (b:X)": "already bound",
	} {
		_, err := Build(mustParse(t, q), testCatalog(t, "Person", "R", "S"), StaticStats{})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one containing %q", q, err, want)
		}
	}
}

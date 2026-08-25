package plan

import (
	"testing"

	"triegraph/internal/cypher"
)

// stats where Person is common and Country is rare.
func skewStats() StaticStats {
	return StaticStats{
		Labels:   map[uint16]float64{1: 1_000_000, 2: 200}, // 1=Person 2=Country
		ETypes:   map[uint16]float64{3: 5_000_000},         // 3=IS_LOCATED_IN
		OutDeg:   map[uint16]float64{3: 5},
		InDeg:    map[uint16]float64{3: 25_000},
		Vertices: 1_000_200,
	}
}

func planFor(t *testing.T, q string) Node {
	t.Helper()
	st := mustParse(t, q)
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN"), skewStats())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// The rarer label anchors the scan (spec §8.3 rule 2), regardless of which
// side the user wrote first.
func TestAnchorPicksRarerLabel(t *testing.T) {
	for _, q := range []string{
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) RETURN p",
		"MATCH (c:Country)<-[:IS_LOCATED_IN]-(p:Person) RETURN p",
	} {
		n := planFor(t, q)
		scan := findScan(t, n)
		if scan.Label != 2 {
			t.Errorf("%s: anchored on label %d, want 2 (Country, the rarer)", q, scan.Label)
		}
	}
}

// Having anchored on Country, the expansion must run along the in-edge,
// because it is Country that is bound.
func TestExpandDirectionFollowsAnchor(t *testing.T) {
	n := planFor(t, "MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) RETURN p")
	e := findExpand(t, n)
	if e.From != "c" {
		t.Errorf("expanding from %q, want c (the anchored variable)", e.From)
	}
	if e.Dir != cypher.DirIn {
		t.Errorf("direction = %d, want DirIn (Country <- Person)", e.Dir)
	}
}

// A predicate on a variable must sit directly above the operator that
// binds it, not at the top of the plan (spec §8.3 rule 2, pushdown).
func TestPredicatePushdown(t *testing.T) {
	st := mustParse(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE c.name = 'UK' RETURN p")
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN", "name"), skewStats())
	if err != nil {
		t.Fatal(err)
	}
	f := findFilter(t, n)
	if _, ok := f.children()[0].(*Scan); !ok {
		t.Errorf("filter sits above %T, want *Scan (predicate only needs c)", f.children()[0])
	}
}

func TestCyclicPatternRoutesToIntersect(t *testing.T) {
	st := mustParse(t,
		"MATCH (a:Person)-[:IS_LOCATED_IN]->(b:Person)-[:IS_LOCATED_IN]->(c:Person)"+
			"-[:IS_LOCATED_IN]->(a) RETURN a")
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN"), skewStats())
	if err != nil {
		t.Fatal(err)
	}
	if !hasIntersect(n) {
		t.Error("triangle did not produce an Intersect node; it would not use WCOJ")
	}
}

func TestAcyclicPatternDoesNotUseIntersect(t *testing.T) {
	n := planFor(t, "MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) RETURN p")
	if hasIntersect(n) {
		t.Error("acyclic pattern routed to WCOJ; binary expansion is cheaper here")
	}
}

func walk(n Node, fn func(Node)) {
	if n == nil {
		return
	}
	fn(n)
	for _, c := range n.children() {
		walk(c, fn)
	}
}

func findScan(t *testing.T, n Node) *Scan {
	t.Helper()
	var out *Scan
	walk(n, func(x Node) {
		if s, ok := x.(*Scan); ok && out == nil {
			out = s
		}
	})
	if out == nil {
		t.Fatal("no Scan in plan")
	}
	return out
}

func findExpand(t *testing.T, n Node) *ExpandOp {
	t.Helper()
	var out *ExpandOp
	walk(n, func(x Node) {
		if e, ok := x.(*ExpandOp); ok && out == nil {
			out = e
		}
	})
	if out == nil {
		t.Fatal("no ExpandOp in plan")
	}
	return out
}

func findFilter(t *testing.T, n Node) *FilterOp {
	t.Helper()
	var out *FilterOp
	walk(n, func(x Node) {
		if f, ok := x.(*FilterOp); ok && out == nil {
			out = f
		}
	})
	if out == nil {
		t.Fatal("no FilterOp in plan")
	}
	return out
}

func hasIntersect(n Node) bool {
	found := false
	walk(n, func(x Node) {
		if _, ok := x.(*Intersect); ok {
			found = true
		}
	})
	return found
}

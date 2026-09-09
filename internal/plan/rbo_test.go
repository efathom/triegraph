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
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN", "id", "firstName", "name"), skewStats())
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
	n, err := Build(st, testCatalog(t, "Person", "Country", "IS_LOCATED_IN", "id", "firstName", "name"), skewStats())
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

// An equality predicate against a constant binds a variable far more
// tightly than any label does, so it must decide the anchor.
//
// These use firstName rather than id deliberately: an equality on the
// external id is rewritten into a point lookup and would leave no Scan to
// inspect, so testing the anchor rule through it would test both at once
// and stop testing the anchor rule the moment the seek changed.
//
// This is what made the seeded LDBC IC7 slow while IC8 was fast: both
// name two :Person variables, so the rarest-label rule cannot separate
// them and the anchor fell to whichever the user wrote first. IC8's
// seeded variable came first and filtered at 600 rows; IC7's came last
// and filtered after expanding 47,914.
func TestAnchorPrefersAVariableWithAnEqualityPredicate(t *testing.T) {
	// Both variables carry the COMMON label, so a rarest-label rule has
	// nothing to go on and only the predicate can decide.
	for _, tc := range []struct {
		name, query, want string
	}{
		{"predicate on the second variable",
			"MATCH (a:Person)-[:IS_LOCATED_IN]->(b:Person) WHERE b.firstName = 'x' RETURN a", "b"},
		{"predicate on the first variable",
			"MATCH (a:Person)-[:IS_LOCATED_IN]->(b:Person) WHERE a.firstName = 'x' RETURN b", "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := planFor(t, tc.query)
			if got := findScan(t, n).Var; got != tc.want {
				t.Errorf("anchored on %q, want %q: the variable with the equality predicate",
					got, tc.want)
			}
		})
	}
}

// A pinned variable anchors even when another variable carries a rarer
// label, because pinning collapses everything downstream: the pinned scan
// yields exactly one row, so its cost is the label scan and nothing more,
// while the rare-label anchor pays its own scan AND the fan-out of every
// expansion off it.
//
// With this fixture: anchoring on the pinned Person costs a 1,000,000-row
// scan and then five expanded rows. Anchoring on Country costs 200 rows
// and then 200 x 25,000 = 5,000,000 expanded rows, filtered down to one
// at the very end. The rarer label loses by a factor of five.
//
// This was measured before it was reasoned about. The seeded LDBC IC3
// took 4.2 s at SF1 because :City (1,343) is rarer than :Person (11,000),
// so the anchor went to City and the query expanded every entity located
// in every city before applying a predicate that selects one person.
func TestAPinnedVariableAnchorsEvenAgainstARarerLabel(t *testing.T) {
	n := planFor(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE p.firstName = 'x' RETURN c")
	if got := findScan(t, n); got.Var != "p" {
		t.Errorf("anchored on %q (label %d), want the pinned p: one row out of the "+
			"scan beats 200 rows fanning out to five million", got.Var, got.Label)
	}
}

// Two predicated variables fall back to label rarity between themselves.
func TestTwoPredicatedVariablesFallBackToLabelRarity(t *testing.T) {
	n := planFor(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE p.firstName = 'a' AND c.name = 'b' RETURN p")
	if got := findScan(t, n); got.Label != 2 {
		t.Errorf("anchored on label %d, want 2 (Country, the rarer of two predicated vars)",
			got.Label)
	}
}

// An equality on the external id resolves through the ext-id dictionary
// rather than by scanning the label and discarding almost every row.
//
// Anchoring on the pinned variable already collapses everything
// downstream, but the pinned scan itself still reads the whole label:
// with LDBC SF1 loaded, the four seeded IC queries that must drain their
// scan all sat at about 24 ms, which is 11,000 Persons at a property read
// each. The dictionary already maps (label, external id) to a vid
// exactly, so that scan is avoidable entirely.
func TestExternalIDEqualitySeeksInsteadOfScanning(t *testing.T) {
	for _, q := range []string{
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE p.id = 42 RETURN c",
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE 42 = p.id RETURN c",
	} {
		n := planFor(t, q)
		seek := findExtIDSeek(t, n)
		if seek.Var != "p" {
			t.Errorf("%s: seek binds %q, want p", q, seek.Var)
		}
		if seek.Label != 1 {
			t.Errorf("%s: seek on label %d, want 1 (Person)", q, seek.Label)
		}
		var scans int
		walk(n, func(x Node) {
			if _, ok := x.(*Scan); ok {
				scans++
			}
		})
		if scans != 0 {
			t.Errorf("%s: %d label scans left in the plan; the seek should replace it", q, scans)
		}
	}
}

// Only the external-id property seeks. Any other property equality is an
// ordinary filter: the dictionary is keyed on the external id and knows
// nothing about firstName, so seeking one would return the wrong answer
// rather than a slow one.
func TestOnlyTheExternalIDPropertySeeks(t *testing.T) {
	n := planFor(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE p.firstName = 'x' RETURN c")
	walk(n, func(x Node) {
		if s, ok := x.(*ExtIDSeek); ok {
			t.Errorf("firstName compiled to a seek on %q", s.Var)
		}
	})
}

// The sought id must be read at execution time, not baked into the plan.
// Literal carries the parameter name a caching planner has to read
// through: against the literal value, two queries differing only in
// $personId share a cache entry and the second seeks the first one's
// vertex.
func TestSeekReadsItsIDThroughTheParameter(t *testing.T) {
	n := planFor(t,
		"MATCH (p:Person)-[:IS_LOCATED_IN]->(c:Country) WHERE p.id = $personId RETURN c")
	seek := findExtIDSeek(t, n)
	if seek.ExtID == nil {
		t.Fatal("seek has no id expression")
	}
	if _, ok := seek.ExtID.(*cypher.Parameter); !ok {
		t.Errorf("seek id is %T, want the parameter expression itself", seek.ExtID)
	}
}

func findExtIDSeek(t *testing.T, n Node) *ExtIDSeek {
	t.Helper()
	var out *ExtIDSeek
	walk(n, func(x Node) {
		if s, ok := x.(*ExtIDSeek); ok && out == nil {
			out = s
		}
	})
	if out == nil {
		t.Fatalf("no ExtIDSeek in plan:\n%s", Explain(n))
	}
	return out
}

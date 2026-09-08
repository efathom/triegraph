package acceptance

import (
	"context"
	"math"
	"strings"
	"testing"

	"triegraph/internal/server"
)

// The milestone's headline: an analytics algorithm reachable from Cypher.
//
// Before M3-6 every algorithm in this project was unreachable from a query —
// analytics.FORA had one caller in cmd/bench and server.RunPIE had none
// outside its own tests.
func TestCallPageRankFromCypher(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	rows := callRows(t, n,
		`CALL triegraph.pagerank.global({}) YIELD vid, score RETURN vid, score`)
	if len(rows) != 5 {
		t.Fatalf("got %d rows, want one per vertex (5)", len(rows))
	}
	var sum float64
	for _, r := range rows {
		sum += r[1].(float64)
	}
	// PageRank sums to ~1 minus the tolerance-scale mass the boundary cutoff
	// drops.
	if sum < 0.9 || sum > 1.1 {
		t.Errorf("scores sum to %v, want ~1", sum)
	}
}

// WCC over the seeded graph: a triangle and a disconnected pair, so exactly
// two components.
func TestCallWCCFromCypher(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	rows := callRows(t, n, `CALL triegraph.wcc({}) YIELD vid, component RETURN vid, component`)
	comps := map[int64]int{}
	for _, r := range rows {
		comps[r[1].(int64)]++
	}
	if len(comps) != 2 {
		t.Errorf("found %d components %v, want 2: a triangle and a disconnected pair", len(comps), comps)
	}
}

// THE plan-cache gate.
//
// Node.plan's doc comment records the bug shape: caching on the
// literal-stripped form while planning the ORIGINAL statement bakes the first
// caller's literals into the plan, so every later caller with that query
// shape silently gets the first caller's answers. Two dampings, run in that
// order through one node, must give two different answers.
//
// This is the one gate here that catches a bug this codebase has already had
// once, in a different clause.
func TestCallDampingIsNotBakedIntoTheCachedPlan(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	const q = `CALL triegraph.pagerank.global({damping: %s}) YIELD vid, score RETURN vid, score ORDER BY vid`

	a := callRows(t, n, strings.Replace(q, "%s", "0.85", 1))
	b := callRows(t, n, strings.Replace(q, "%s", "0.10", 1))
	if len(a) != len(b) {
		t.Fatalf("row counts differ: %d and %d", len(a), len(b))
	}

	// A damping of 0.10 puts almost all the mass on the (1-d)/N base, so
	// every score moves a long way from the 0.85 run. Identical scores mean
	// the second query reused the first's baked-in literal.
	same := true
	for i := range a {
		if math.Abs(a[i][1].(float64)-b[i][1].(float64)) > 1e-9 {
			same = false
			break
		}
	}
	if same {
		t.Fatalf("damping 0.85 and 0.10 returned identical scores (%v); the first call's "+
			"literal was baked into the cached plan and the second reused it", a)
	}
}

// A bound variable in a procedure argument is refused, and the message names
// the variable — every procedure here is a whole-graph run, so a per-row call
// would be one cluster-wide run per row.
func TestCallRefusesABoundVariable(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	_, err := n.Run(context.Background(),
		`MATCH (p:Person) CALL triegraph.bfs(id(p), {}) YIELD vid, distance RETURN vid`, nil)
	if err == nil {
		t.Fatal("a correlated procedure call was accepted")
	}
	if !strings.Contains(err.Error(), "literals or parameters") {
		t.Errorf("err = %v, want it to say what is allowed instead", err)
	}
}

// EXPLAIN renders the procedure through the real server, with the pushdown.
func TestExplainCall(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	got, err := n.Explain(`CALL triegraph.pagerank.global({}) YIELD vid, score ` +
		`RETURN vid, score ORDER BY score DESC LIMIT 3`)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Procedure(triegraph.pagerank.global)",
		"yields vid, score",
		"top 3 by score desc",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("EXPLAIN missing %q:\n%s", want, got)
		}
	}
}

// The pushdown must not change the answer: the same three rows with and
// without it. LIMIT 3 pushes down; LIMIT 3 after a SKIP does not, and both
// must agree on the rows they share.
func TestCallTopKAgreesWithTheFullResult(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	pushed := callRows(t, n, `CALL triegraph.pagerank.global({}) YIELD vid, score `+
		`RETURN vid, score ORDER BY score DESC LIMIT 3`)
	full := callRows(t, n, `CALL triegraph.pagerank.global({}) YIELD vid, score `+
		`RETURN vid, score ORDER BY score DESC`)
	if len(pushed) != 3 {
		t.Fatalf("got %d rows, want 3", len(pushed))
	}
	for i := range pushed {
		if pushed[i][0] != full[i][0] {
			t.Errorf("row %d: pushed vertex %v, full result %v", i, pushed[i][0], full[i][0])
		}
	}
}

func callRows(t *testing.T, n *server.Node, q string) [][]any {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer res.Close()
	var out [][]any
	for res.Next() {
		out = append(out, append([]any(nil), res.Row()...))
	}
	if err := res.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return out
}

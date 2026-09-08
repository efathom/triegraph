package cypher

import "testing"

// TestNormalizeEquivalence: structurally identical queries with different
// literals share one plan-cache key; parameters are rebound in order.
func TestNormalizeEquivalence(t *testing.T) {
	a := mustParse(t, `MATCH (n:Person {name: 'Alice'}) WHERE n.age > 30 RETURN n LIMIT 10`)
	b := mustParse(t, `MATCH (n:Person {name: 'Bob'}) WHERE n.age > 40 RETURN n LIMIT 10`)
	ka, pa := Normalize(a)
	kb, pb := Normalize(b)
	if ka != kb {
		t.Fatalf("keys differ: %x vs %x", ka, kb)
	}
	if len(pa) != len(pb) || len(pa) != 2 {
		t.Fatalf("params = %v / %v", pa, pb)
	}
	if pa["$np0"] != "Alice" || pb["$np0"] != "Bob" {
		t.Fatalf("first literal: %v / %v", pa["$np0"], pb["$np0"])
	}
	if pa["$np1"] != int64(30) || pb["$np1"] != int64(40) {
		t.Fatalf("second literal: %v / %v", pa["$np1"], pb["$np1"])
	}
}

// TestNormalizeStructureSensitivity: different shapes must not collide.
func TestNormalizeStructureSensitivity(t *testing.T) {
	pairs := [][2]string{
		{"MATCH (n:Person) RETURN n", "MATCH (n:Company) RETURN n"},
		{"MATCH (n) RETURN n.age", "MATCH (n) RETURN n.name"},
		{"MATCH (n) RETURN n", "MATCH (n) RETURN n, n"},
		{"MATCH (a)-[:KNOWS]->(b) RETURN a", "MATCH (a)<-[:KNOWS]-(b) RETURN a"},
		{"RETURN 1 + 2", "RETURN 1 * 2"},
		{"MATCH (n) RETURN n ORDER BY n.x", "MATCH (n) RETURN n ORDER BY n.x DESC"},
		{"RETURN 1", "RETURN 1 LIMIT 1"},
	}
	for _, p := range pairs {
		sa := mustParse(t, p[0])
		sb := mustParse(t, p[1])
		ka, _ := Normalize(sa)
		kb, _ := Normalize(sb)
		if ka == kb {
			t.Fatalf("keys collide: %q vs %q -> %x", p[0], p[1], ka)
		}
	}
}

// TestNormalizeDeterministic: the same input normalizes identically even
// when property-map literal order differs.
func TestNormalizeDeterministic(t *testing.T) {
	a := mustParse(t, `MATCH (n {b: 2, a: 1}) RETURN n`)
	b := mustParse(t, `MATCH (n {a: 1, b: 2}) RETURN n`)
	ka, _ := Normalize(a)
	kb, _ := Normalize(b)
	if ka != kb {
		t.Fatalf("keys differ: %x vs %x", ka, kb)
	}
}

// TestNormalizePureParam: a query that is already parameterized is its own
// key (no literals to strip).
func TestNormalizePureParam(t *testing.T) {
	st := mustParse(t, "MATCH (n {name: $name}) RETURN n")
	key, params := Normalize(st)
	if len(params) != 0 {
		t.Fatalf("params = %v", params)
	}
	st2 := mustParse(t, "MATCH (n {name: $other}) RETURN n")
	key2, _ := Normalize(st2)
	if key != key2 {
		t.Fatalf("param names should not affect key: %x vs %x", key, key2)
	}
}

// Literals inside a CALL must lift to $np parameters like everywhere else.
//
// This is not cosmetic. Node.plan's doc comment records the bug: caching on
// the literal-stripped form while planning the ORIGINAL statement bakes the
// first caller's literals into the plan, and every later caller with that
// query shape silently gets the first caller's answers. A damping baked into
// a cached plan is exactly that bug.
func TestNormalizeLiftsCallLiterals(t *testing.T) {
	a := mustParse(t, `CALL triegraph.pagerank.global({damping: 0.85}) YIELD vid, score RETURN vid`)
	b := mustParse(t, `CALL triegraph.pagerank.global({damping: 0.90}) YIELD vid, score RETURN vid`)

	ka, pa := Normalize(a)
	kb, pb := Normalize(b)
	if ka != kb {
		t.Errorf("the two queries got different cache keys, so they share no plan")
	}
	if len(pa) == 0 || len(pb) == 0 {
		t.Fatal("no literal was lifted out of the CALL")
	}
	same := len(pa) == len(pb)
	for k, v := range pa {
		if pb[k] != v {
			same = false
		}
	}
	if same {
		t.Errorf("both queries lifted identical parameters %v; the damping was not lifted", pa)
	}
}

// The procedure NAME is part of the query's shape, not a literal: two
// different procedures must never share a cached plan.
func TestNormalizeKeepsTheProcedureName(t *testing.T) {
	a := mustParse(t, `CALL triegraph.wcc({}) YIELD vid, component RETURN vid`)
	b := mustParse(t, `CALL triegraph.bfs({}) YIELD vid, distance RETURN vid`)
	_, ca, _ := NormalizeCanonical(a)
	_, cb, _ := NormalizeCanonical(b)
	if ca == cb {
		t.Fatalf("two different procedures produced the same canonical form %q; they would share a plan", ca)
	}
}

package cypher

import "testing"

// FuzzParse asserts the one invariant the network-facing entry point owes
// its caller: for any input, Parse either returns a *Statement or a
// classified *Error — never a panic, and never both nil.
//
// Run longer with:
//
//	go test ./internal/cypher/ -run '^$' -fuzz FuzzParse -fuzztime 60s
func FuzzParse(f *testing.F) {
	seeds := []string{
		"MATCH (n:Person) RETURN n",
		"MATCH (a)-[r:KNOWS*1..3]->(b) WHERE a.age > 30 RETURN a, b ORDER BY a.name DESC SKIP 1 LIMIT 10",
		"MERGE (n:X) ON CREATE SET n.a = 1 ON MATCH SET n.b = 2 RETURN n",
		"MATCH (n) SET x = 1, n.y = 2 REMOVE n:Label RETURN *",
		"UNWIND [1, 2.5, 'a', true, null] AS x RETURN x[..2], x[1..], x[0..1]",
		"RETURN 2^3^2, 1 < 2 < 3, 'a' STARTS WITH 'b', x IS NOT NULL",
		"MATCH (n) WITH n WHERE n:A RETURN count(*), count(DISTINCT n)",
		"MATCH (n) RETURN n UNION ALL MATCH (m) RETURN m",
		"CREATE (a {k: $p, j: [1, {z: 2}]}) DETACH DELETE a",
		"RETURN 99999999999999999999",
		"RETURN 0x1f, 0o17, 1_000, 1e5, 1.5f",
		"RETURN '\\u0041\\t\\101'",
		// CALL, both forms. Without these the fuzzer explores the procedure
		// surface only by accident, which is how a Normalize panic on a Call
		// clause reached CI instead of a local run.
		"CALL triegraph.wcc({}) YIELD vid, component",
		"CALL triegraph.pagerank.global({damping: 0.85}) YIELD vid, score RETURN vid, score",
		"CALL triegraph.bfs($src, {maxSupersteps: 50}) YIELD vid, distance AS d RETURN d",
		"MATCH (n) CALL a.b({}) YIELD x RETURN n, x",
		"CALL a() YIELD *",
		"CALL a({}) YIELD x WHERE x > 1 RETURN x",
		"",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, text string) {
		st, err := Parse(text)
		if err != nil {
			var e *Error
			if !asError(err, &e) {
				t.Fatalf("Parse(%q) error = %T, want *cypher.Error", text, err)
			}
			if st != nil {
				t.Fatalf("Parse(%q) returned both a statement and an error", text)
			}
			return
		}
		if st == nil {
			t.Fatalf("Parse(%q) returned no statement and no error", text)
		}
		// A statement that parses must also normalize: Normalize panics on
		// any AST node its encoder does not handle, so this pins the two
		// together — the visitor cannot grow a node the plan cache ignores.
		Normalize(st)
	})
}

func asError(err error, target **Error) bool {
	e, ok := err.(*Error)
	if ok {
		*target = e
	}
	return ok
}

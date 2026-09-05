package cypher

import (
	"strings"
	"testing"
)

// Reusing a statement is safe: Normalize stamps literals in place, but the
// walk order is fixed, so a second Normalize assigns exactly the same
// parameter names, key and values. If it did not, an EXPLAIN followed by a
// RUN of the same parsed statement could plan against stale stamps.
func TestNormalizeRestampIsStable(t *testing.T) {
	st := mustParse(t, `MATCH (n:Person {name: 'Alice'}) WHERE n.age > 30 RETURN n`)
	k1, p1 := Normalize(st)
	k2, p2 := Normalize(st)
	if k1 != k2 {
		t.Fatalf("re-normalize changed the key: %x vs %x", k1, k2)
	}
	if len(p1) != len(p2) {
		t.Fatalf("re-normalize changed the params: %v vs %v", p1, p2)
	}
	for k, v := range p1 {
		if p2[k] != v {
			t.Fatalf("param %s = %v, then %v", k, v, p2[k])
		}
	}
	// Every literal stamp still resolves through the fresh params.
	var stamps []string
	var walk func(e Expr)
	walk = func(e Expr) {
		if e == nil {
			return
		}
		if l, ok := e.(*Literal); ok {
			stamps = append(stamps, l.Param)
		}
		switch n := e.(type) {
		case *Comparison:
			walk(n.L)
			walk(n.R)
		}
	}
	for _, c := range st.Clauses {
		if m, ok := c.(*Match); ok {
			for _, p := range m.Patterns {
				for _, part := range p.Parts {
					for _, n := range part.Nodes {
						for _, v := range n.Props {
							walk(v)
						}
					}
				}
			}
			walk(m.Where)
		}
	}
	if len(stamps) != 2 {
		t.Fatalf("stamps = %v, want two lifted literals", stamps)
	}
	for _, s := range stamps {
		if _, ok := p2[s]; !ok {
			t.Fatalf("stamp %q does not resolve through the fresh params %v", s, p2)
		}
	}
}

type bogusClause struct{}

func (*bogusClause) clause() {}

type bogusExpr struct{}

func (*bogusExpr) expr() {}

// Unknown node types reach the encoder only through hand-built statements
// (the parser produces known nodes). The Err variants report them instead
// of panicking.
func TestNormalizeErrRejectsUnknownNodes(t *testing.T) {
	if _, _, err := NormalizeErr(&Statement{Clauses: []Clause{&bogusClause{}}}); err == nil ||
		!strings.Contains(err.Error(), "bogusClause") {
		t.Fatalf("err = %v, want the clause type named", err)
	}
	st := mustParse(t, "RETURN 1")
	st.Clauses[0].(*Return).Items[0].Expr = &bogusExpr{}
	if _, _, err := NormalizeErr(st); err == nil ||
		!strings.Contains(err.Error(), "bogusExpr") {
		t.Fatalf("err = %v, want the expression type named", err)
	}
	if _, _, _, err := NormalizeCanonicalErr(nil); err == nil {
		t.Fatal("nil statement accepted, want an error")
	}
	// The Err variant agrees with the panicking one on every supported query.
	for _, q := range []string{
		`MATCH (n:Person {name: 'Alice'}) WHERE n.age > 30 RETURN n`,
		"MATCH (a)-[:KNOWS]->(b) RETURN a, b ORDER BY a SKIP 1 LIMIT 2",
		"UNWIND [1, 2] AS x RETURN DISTINCT x",
		"MERGE (a:Person) RETURN a",
	} {
		a := mustParse(t, q)
		b := mustParse(t, q)
		ka, pa := Normalize(a)
		kb, pb, err := NormalizeErr(b)
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		if ka != kb {
			t.Fatalf("%q: keys %x vs %x", q, ka, kb)
		}
		if len(pa) != len(pb) {
			t.Fatalf("%q: params %v vs %v", q, pa, pb)
		}
		for k, v := range pa {
			if pb[k] != v {
				t.Fatalf("%q: param %s = %v vs %v", q, k, v, pb[k])
			}
		}
	}
}

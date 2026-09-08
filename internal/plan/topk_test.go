package plan

import (
	"strings"
	"testing"
)

const topKCall = `CALL triegraph.pagerank.global({}) YIELD vid, score RETURN vid, score `

// The common shape pushes down, and EXPLAIN says so.
func TestTopKPushesDown(t *testing.T) {
	got := Explain(mustBuild(t, topKCall+`ORDER BY score DESC LIMIT 20`))
	if !strings.Contains(got, "top 20 by score desc") {
		t.Errorf("no pushdown annotation:\n%s", got)
	}
	// The Sort and Limit STAY. Removing them would make the final order
	// depend on the order fragments were merged in.
	for _, want := range []string{"Sort", "Limit"} {
		if !strings.Contains(got, want) {
			t.Errorf("%s was removed by the pushdown:\n%s", want, got)
		}
	}
	// The estimate follows the pushdown: the procedure now returns 20 rows,
	// not one per vertex.
	if !strings.Contains(got, "rows=20") {
		t.Errorf("the estimate does not reflect the pushdown:\n%s", got)
	}
}

// An ascending order pushes down too, with the direction carried.
func TestTopKPushesDownAscending(t *testing.T) {
	got := Explain(mustBuild(t, topKCall+`ORDER BY score LIMIT 5`))
	if !strings.Contains(got, "top 5 by score asc") {
		t.Errorf("no ascending pushdown:\n%s", got)
	}
}

// A rename is still a pass-through: the column is traced back through it.
func TestTopKPushesDownThroughARename(t *testing.T) {
	got := Explain(mustBuild(t,
		`CALL triegraph.pagerank.global({}) YIELD vid, score AS s RETURN vid, s ORDER BY s DESC LIMIT 3`))
	if !strings.Contains(got, "top 3 by score desc") {
		t.Errorf("a renamed column was not traced back to the procedure's own:\n%s", got)
	}
}

// Shapes that must NOT push down. Each would return the wrong rows if it did.
func TestTopKDeclines(t *testing.T) {
	for _, c := range []struct{ tail, why string }{
		{`ORDER BY score DESC, vid LIMIT 20`, "two sort keys: the tiebreak is global, not per fragment"},
		{`ORDER BY vid LIMIT 20`, "ranked by identity, which a per-fragment top-k cannot give"},
		{`ORDER BY score DESC SKIP 5 LIMIT 20`, "a skip needs rows the fragments were told not to send"},
		{`ORDER BY score DESC`, "no limit: there is no k"},
	} {
		got := Explain(mustBuild(t, topKCall+c.tail))
		if strings.Contains(got, "top ") {
			t.Errorf("%q pushed down, but %s:\n%s", c.tail, c.why, got)
		}
	}
}

// An expression over the value column cannot be pushed: the fragment holds
// the raw value and has no way to rank by the expression.
func TestTopKDeclinesOnAnExpression(t *testing.T) {
	got := Explain(mustBuild(t,
		`CALL triegraph.pagerank.global({}) YIELD vid, score RETURN vid, score * 2 AS s ORDER BY s DESC LIMIT 20`))
	if strings.Contains(got, "top ") {
		t.Errorf("an expression over the value column pushed down:\n%s", got)
	}
}

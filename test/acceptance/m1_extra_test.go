package acceptance

import (
	"context"
	"sort"
	"testing"
)

// DISTINCT collapses the cross-product duplicates: 25 (a, b) pairs project
// to 5 distinct names.
func TestM1DistinctDedupes(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	got := collectStrings(t, n,
		"MATCH (a:Person), (b:Person) RETURN DISTINCT a.name AS name", 1)
	if len(got) != 5 {
		t.Fatalf("DISTINCT returned %d rows, want 5", len(got))
	}
	names := []string{got[0][0], got[1][0], got[2][0], got[3][0], got[4][0]}
	sort.Strings(names)
	for i, w := range []string{"A", "B", "C", "D", "E"} {
		if names[i] != w {
			t.Fatalf("DISTINCT names = %v, want [A B C D E]", names)
		}
	}
}

// ORDER BY ... DESC with SKIP/LIMIT pages through the names backwards:
// E D C B A, skip 1, take 2 -> D C.
func TestM1OrderBySkipLimit(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	got := collectStrings(t, n,
		"MATCH (p:Person) RETURN p.name AS name ORDER BY name DESC SKIP 1 LIMIT 2", 1)
	if len(got) != 2 || got[0][0] != "D" || got[1][0] != "C" {
		t.Fatalf("ORDER BY DESC SKIP 1 LIMIT 2 = %v, want [[D] [C]]", got)
	}

	asc := collectStrings(t, n,
		"MATCH (p:Person) RETURN p.name AS name ORDER BY name SKIP 0 LIMIT 5", 1)
	for i, w := range []string{"A", "B", "C", "D", "E"} {
		if asc[i][0] != w {
			t.Fatalf("ORDER BY ASC = %v, want A..E in order", asc)
		}
	}
}

// count(*) over an empty match is a single row of 0 — not zero rows.
func TestM1CountOverEmptyInputIsZero(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	res, err := n.Run(context.Background(),
		"MATCH (p:Person) WHERE p.name = 'ZZZ' RETURN count(*) AS c", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
		row := res.Row()
		if len(row) != 1 {
			t.Fatalf("row has %d columns, want 1", len(row))
		}
		c, ok := row[0].(int64)
		if !ok || c != 0 {
			t.Fatalf("count(*) = %v (%T), want int64(0)", row[0], row[0])
		}
	}
	if rows != 1 {
		t.Fatalf("count(*) over empty input returned %d rows, want 1", rows)
	}
	if err := res.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
}

// A drained result reports its error state through Err: nil on success, and
// Next() == false is only the end of rows when Err() agrees.
func TestM1ResultErrAfterExhaustion(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	res, err := n.Run(context.Background(), "MATCH (p:Person) RETURN p.name AS name", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	for res.Next() {
	}
	if err := res.Err(); err != nil {
		t.Fatalf("drained query Err() = %v, want nil", err)
	}
	if res.Next() {
		t.Fatal("Next() after exhaustion returned true")
	}

	// Rejected constructs fail the query instead of returning rows.
	for _, q := range []string{
		"MATCH (a:Person) RETURN a UNION MATCH (a:Person) RETURN a",
		"OPTIONAL MATCH (a:Person) RETURN a",
		"MERGE (a:Person) ON MATCH SET a.name = 'x' RETURN a",
	} {
		if _, err := n.Run(context.Background(), q, nil); err == nil {
			t.Fatalf("%q: Run succeeded, want an explicit unsupported-construct error", q)
		}
	}
}

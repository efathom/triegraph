package server

import (
	"context"
	"testing"
)

func TestExecutorRunsAQueryEndToEnd(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		alice, err := w.Vertex("Person", map[string]any{"name": "Alice"})
		if err != nil {
			return err
		}
		bob, err := w.Vertex("Person", map[string]any{"name": "Bob"})
		if err != nil {
			return err
		}
		return w.Edge(alice, "KNOWS", bob)
	}); err != nil {
		t.Fatal(err)
	}

	res, err := n.Run(context.Background(),
		"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	if got := res.Columns(); len(got) != 2 || got[0] != "a.name" {
		t.Fatalf("columns = %v", got)
	}
	var rows [][]any
	for res.Next() {
		rows = append(rows, append([]any(nil), res.Row()...))
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	if rows[0][0] != "Alice" || rows[0][1] != "Bob" {
		t.Errorf("row = %v, want [Alice Bob]", rows[0])
	}
}

// A syntax error reaches the caller as an error, not a panic or an empty
// result — Bolt turns it into FAILURE.
func TestExecutorReportsSyntaxErrors(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if _, err := n.Run(context.Background(), "MATCH (", nil); err == nil {
		t.Fatal("invalid query accepted")
	}
}

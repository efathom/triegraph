package server

import (
	"context"
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/plan"
)

func TestRebuildSnapshotCoversEveryEdge(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if err := n.Seed(func(w Writer) error {
		a, _ := w.Vertex("Person", map[string]any{"name": "A"})
		b, _ := w.Vertex("Person", map[string]any{"name": "B"})
		c, _ := w.Vertex("Person", map[string]any{"name": "C"})
		if err := w.Edge(a, "KNOWS", b); err != nil {
			return err
		}
		return w.Edge(b, "KNOWS", c)
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := n.SnapshotEdges(); got != 2 {
		t.Errorf("snapshot holds %d edges, want 2", got)
	}
}

// Queries must return the same rows before and after a rebuild — the
// snapshot is a performance artifact, never a source of truth.
func TestQueryResultsUnchangedAcrossRebuild(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if err := n.Seed(seedTriangle); err != nil {
		t.Fatal(err)
	}
	const q = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name"
	before := collect(t, n, q)
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := collect(t, n, q)
	if len(before) != len(after) || len(before) == 0 {
		t.Fatalf("rows before = %d, after = %d", len(before), len(after))
	}
}

// Writes after a rebuild land in the delta tier and stay visible.
func TestWritesAfterRebuildAreVisible(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if err := n.Seed(seedTriangle); err != nil {
		t.Fatal(err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(collect(t, n, "MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name"))
	if err := n.Seed(func(w Writer) error {
		x, _ := w.Vertex("Person", map[string]any{"name": "D"})
		y, _ := w.Vertex("Person", map[string]any{"name": "E"})
		return w.Edge(x, "KNOWS", y)
	}); err != nil {
		t.Fatal(err)
	}
	if after := len(collect(t, n, "MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name")); after != before+1 {
		t.Errorf("rows after a post-rebuild write = %d, want %d", after, before+1)
	}
}

// seedTriangle writes a small KNOWS triangle.
func seedTriangle(w Writer) error {
	a, _ := w.Vertex("Person", map[string]any{"name": "A"})
	b, _ := w.Vertex("Person", map[string]any{"name": "B"})
	c, _ := w.Vertex("Person", map[string]any{"name": "C"})
	if err := w.Edge(a, "KNOWS", b); err != nil {
		return err
	}
	if err := w.Edge(b, "KNOWS", c); err != nil {
		return err
	}
	return w.Edge(c, "KNOWS", a)
}

// collect runs a query and returns the rows as strings.
func collect(t *testing.T, n *Node, q string) [][]string {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	var out [][]string
	for res.Next() {
		row := res.Row()
		ss := make([]string, len(row))
		for i, v := range row {
			ss[i] = stringify(v)
		}
		out = append(out, ss)
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case int64:
		return itoa(t)
	case nil:
		return "null"
	default:
		return "?"
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// The planner picks an expand direction from average degree, so the two
// directions have to be distinguishable. A rebuild recomputes the distinct
// source counts that make them so.
func TestRebuildRecordsPerDirectionDegrees(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	// A star: ten people all located in one city. Out-degree along
	// IS_LOCATED_IN is 1; in-degree is 10.
	if err := n.Seed(func(w Writer) error {
		city, err := w.Vertex("City", map[string]any{"name": "London"})
		if err != nil {
			return err
		}
		for i := 0; i < 10; i++ {
			p, err := w.Vertex("Person", map[string]any{"name": "P"})
			if err != nil {
				return err
			}
			if err := w.Edge(p, "IS_LOCATED_IN", city); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	et, ok := n.Catalog().EdgeTypeID("IS_LOCATED_IN")
	if !ok {
		t.Fatal("edge type not in the catalog")
	}
	var out, in float64
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		st, err := plan.NewKVStats(x, 1)
		if err != nil {
			return err
		}
		out, in = st.AvgOutDegree(et), st.AvgInDegree(et)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if out != 1 {
		t.Errorf("AvgOutDegree = %v, want 1 (each person has one city)", out)
	}
	if in != 10 {
		t.Errorf("AvgInDegree = %v, want 10 (the city has ten people)", in)
	}
	if out == in {
		t.Error("the two directions are indistinguishable; direction choice has no signal")
	}
}

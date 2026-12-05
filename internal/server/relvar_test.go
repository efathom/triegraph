package server

import (
	"context"
	"testing"

	"triegraph/internal/bolt"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// seedKnows builds A-[:KNOWS {since:1}]->B, a second, parallel
// A-[:KNOWS {since:2}]->B, and B-[:KNOWS]->C written the old way, with no
// property bytes at all.
func seedKnows(t *testing.T, n *Node) (a, b, c uint64) {
	t.Helper()
	if err := n.Seed(func(w Writer) error {
		var err error
		if a, err = w.Vertex("Person", map[string]any{"name": "A"}); err != nil {
			return err
		}
		if b, err = w.Vertex("Person", map[string]any{"name": "B"}); err != nil {
			return err
		}
		c, err = w.Vertex("Person", map[string]any{"name": "C"})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	et, err := n.Catalog().EnsureEdgeType("KNOWS")
	if err != nil {
		t.Fatal(err)
	}
	since, err := n.Catalog().EnsureProp("since")
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Write(func(x *kv.Txn) error {
		for seq, v := range []int64{1, 2} {
			props := exec.EncodePropMap(map[uint16]exec.Value{since: exec.Int(v)})
			if err := x.SetEdgeOut(n.PID(), a, et, b, uint64(seq+1), props); err != nil {
				return err
			}
			if err := x.SetEdgeIn(n.PID(), b, et, a, uint64(seq+1)); err != nil {
				return err
			}
		}
		if err := x.SetEdgeOut(n.PID(), b, et, c, 3, nil); err != nil {
			return err
		}
		return x.SetEdgeIn(n.PID(), c, et, b, 3)
	}); err != nil {
		t.Fatal(err)
	}
	return a, b, c
}

func openTestNode(t *testing.T) *Node {
	t.Helper()
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func query(t *testing.T, n *Node, q string) [][]any {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	return drain(t, res, err)
}

func drain(t *testing.T, res bolt.Result, err error) [][]any {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	var rows [][]any
	for res.Next() {
		rows = append(rows, append([]any(nil), res.Row()...))
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}

// A relationship variable binds each EDGE, parallel ones included, and
// reads that edge's own properties. An edge written with no property bytes
// reads every property as null.
func TestARelationshipVariableBindsEachEdgeAndItsProperties(t *testing.T) {
	n := openTestNode(t)
	seedKnows(t, n)
	rows := query(t, n, "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.name, r.since, b.name ORDER BY r.since")
	want := [][]any{{"A", int64(1), "B"}, {"A", int64(2), "B"}, {"B", nil, "C"}}
	if len(rows) != len(want) {
		t.Fatalf("rows = %v, want %v", rows, want)
	}
	for i := range want {
		for j := range want[i] {
			if rows[i][j] != want[i][j] {
				t.Fatalf("rows = %v, want %v", rows, want)
			}
		}
	}
}

// Reverse and undirected expansions bind the edge in its stored direction.
func TestARelationshipVariableKeepsTheEdgesDirection(t *testing.T) {
	n := openTestNode(t)
	seedKnows(t, n)
	rows := query(t, n, "MATCH (c:Person {name:'C'})<-[r:KNOWS]-(b) RETURN b.name, r.since")
	if len(rows) != 1 || rows[0][0] != "B" || rows[0][1] != nil {
		t.Fatalf("in: rows = %v, want [[B <nil>]]", rows)
	}
	rows = query(t, n, "MATCH (b:Person {name:'B'})-[r:KNOWS]-(x) RETURN x.name, r.since ORDER BY r.since")
	if len(rows) != 3 || rows[0][0] != "A" || rows[2][0] != "C" {
		t.Fatalf("both: rows = %v, want A,A,C", rows)
	}
}

// An anchor with no label scans every vertex instead of refusing the plan.
func TestAnUnlabelledAnchorScansEveryVertex(t *testing.T) {
	n := openTestNode(t)
	seedKnows(t, n)
	rows := query(t, n, "MATCH (a)-[r:KNOWS]->(b) RETURN a.name, r.since, b.name ORDER BY r.since")
	if len(rows) != 3 {
		t.Fatalf("rows = %v, want 3", rows)
	}
	rows = query(t, n, "MATCH (v) RETURN count(v)")
	if len(rows) != 1 || rows[0][0] != int64(3) {
		t.Fatalf("count = %v, want 3", rows)
	}
}

// A returned relationship reaches Bolt as a Relationship structure, with
// its type name and properties.
func TestARelationshipIsReturnedAsABoltRelationship(t *testing.T) {
	n := openTestNode(t)
	a, b, _ := seedKnows(t, n)
	rows := query(t, n, "MATCH (x:Person {name:'A'})-[r:KNOWS]->(y) RETURN r ORDER BY r.since LIMIT 1")
	if len(rows) != 1 {
		t.Fatalf("rows = %v", rows)
	}
	rel, ok := rows[0][0].(bolt.Relationship)
	if !ok {
		t.Fatalf("r = %T %v, want bolt.Relationship", rows[0][0], rows[0][0])
	}
	if rel.StartID != int64(a) || rel.EndID != int64(b) || rel.Type != "KNOWS" ||
		rel.Props["since"] != int64(1) {
		t.Fatalf("r = %+v", rel)
	}
}

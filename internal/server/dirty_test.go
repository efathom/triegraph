package server

import (
	"context"
	"testing"
)

// Dirt is only consulted through the Tier-1 snapshot, so with no snapshot
// published there is nothing for a vertex to be dirty against. Recording
// it anyway costs a map entry per vertex written, which during a bulk
// load into a fresh node is a map entry per vertex in the graph -- one of
// the two things that ran a scale-10 load out of memory.
func TestWritesBeforeAnySnapshotAreNotTracked(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("Person", map[string]any{"name": "a"})
		if err != nil {
			return err
		}
		b, err := w.Vertex("Person", map[string]any{"name": "b"})
		if err != nil {
			return err
		}
		return w.Edge(a, "KNOWS", b)
	}); err != nil {
		t.Fatal(err)
	}
	if got := n.DirtyVertices(); got != 0 {
		t.Errorf("%d dirty vertices with no snapshot published, want 0", got)
	}

	// Skipping the bookkeeping must not skip the data.
	rows := runRows(t, n, "MATCH (p:Person)-[:KNOWS]->(f:Person) RETURN p.name, f.name")
	if rows != 1 {
		t.Errorf("%d rows, want 1", rows)
	}
}

// Once a snapshot exists, a write must mark itself: the Ring cannot answer
// for a vertex written after it was built.
func TestWritesAfterASnapshotAreTracked(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("Person", map[string]any{"name": "a"})
		if err != nil {
			return err
		}
		b, err := w.Vertex("Person", map[string]any{"name": "b"})
		if err != nil {
			return err
		}
		return w.Edge(a, "KNOWS", b)
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := n.DirtyVertices(); got != 0 {
		t.Fatalf("rebuild left %d dirty vertices", got)
	}

	if err := n.Seed(func(w Writer) error {
		c, err := w.Vertex("Person", map[string]any{"name": "c"})
		if err != nil {
			return err
		}
		d, err := w.Vertex("Person", map[string]any{"name": "d"})
		if err != nil {
			return err
		}
		return w.Edge(c, "KNOWS", d)
	}); err != nil {
		t.Fatal(err)
	}
	if n.DirtyVertices() == 0 {
		t.Error("a write after the snapshot was not recorded")
	}
	if rows := runRows(t, n, "MATCH (p:Person)-[:KNOWS]->(f:Person) RETURN p.name"); rows != 2 {
		t.Errorf("%d rows, want 2", rows)
	}
}

// A rebuild clears the dirty set before it scans and publishes its Ring
// afterwards, so a write landing in that window may be missing from the
// Ring and must re-mark itself. Skipping it would publish a snapshot
// claiming to answer for a vertex it never saw.
//
// The window is checked directly rather than by racing a rebuild, which
// would be timing-dependent and would pass by accident on a fast machine.
func TestAWriteDuringARebuildIsStillTracked(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	n.snapMu.Lock()
	inFlight := n.tracksDirt()
	n.rebuilding = true
	duringRebuild := n.tracksDirt()
	n.rebuilding = false
	n.snapMu.Unlock()

	if inFlight {
		t.Error("dirt tracked with no snapshot and no rebuild in flight")
	}
	if !duringRebuild {
		t.Error("dirt NOT tracked during a rebuild: the published Ring could miss a write")
	}

	n.snapMu.Lock()
	n.rebuilding = true
	n.snapMu.Unlock()
	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("Person", map[string]any{"name": "a"})
		if err != nil {
			return err
		}
		b, err := w.Vertex("Person", map[string]any{"name": "b"})
		if err != nil {
			return err
		}
		return w.Edge(a, "KNOWS", b)
	}); err != nil {
		t.Fatal(err)
	}
	if n.DirtyVertices() == 0 {
		t.Error("a write during a rebuild was not recorded")
	}
}

func runRows(t *testing.T, n *Node, q string) int {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}

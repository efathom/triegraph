package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/index"
)

// seedWalkGraph writes a small connected graph and returns the node.
func seedWalkGraph(t *testing.T) *Node {
	t.Helper()
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Seed(func(w Writer) error {
		a, _ := w.Vertex("Person", map[string]any{"name": "A"})
		b, _ := w.Vertex("Person", map[string]any{"name": "B"})
		c, _ := w.Vertex("Person", map[string]any{"name": "C"})
		for _, e := range [][2]uint64{{a, b}, {b, c}, {c, a}, {a, c}} {
			if err := w.Edge(e[0], "KNOWS", e[1]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// settle waits for the follow-on build to finish. The build is deliberately
// asynchronous, so a test that read the table straight after RebuildSnapshot
// would be racing it.
func settle(t *testing.T, n *Node) {
	t.Helper()
	done := n.walkTableSettled()
	if done == nil {
		t.Fatal("no walk-table build was started by the rebuild")
	}
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the walk-table build did not finish")
	}
}

// The Ring is published first and the table follows. A query between the two
// finds no table and walks live, which is the miss path and is correct.
func TestRebuildPublishesTheRingBeforeTheWalkTable(t *testing.T) {
	n := seedWalkGraph(t)

	// A build that blocks until released, so the window between the two
	// publications is observable rather than instantaneous.
	release := make(chan struct{})
	n.setWalkBuild(func(r *index.Ring, epoch uint64) (map[uint16]*index.WalkTable, error) {
		<-release
		return buildWalkTables(r, epoch)
	})

	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	// RebuildSnapshot has returned, so the Ring is live...
	if got := n.SnapshotEdges(); got != 4 {
		t.Fatalf("snapshot holds %d edges, want 4; the Ring was not published before the table", got)
	}
	// ...and the table is not, because its build is still blocked.
	if got := n.WalkTables(); got != 0 {
		t.Errorf("%d walk tables were published while the build was still running", got)
	}

	close(release)
	settle(t, n)

	if n.WalkTables() != 1 {
		t.Fatalf("%d walk tables after the build finished, want 1 (this graph has one edge type)", n.WalkTables())
	}
	for _, et := range walkEtypes(t, n) {
		tbl := n.WalkTable(et)
		if tbl == nil {
			t.Fatalf("no walk table for edge type %d", et)
		}
		if tbl.Starts() != 3 {
			t.Errorf("the table for edge type %d covers %d start vertices, want 3", et, tbl.Starts())
		}
		if tbl.Alpha() != WalkTableAlpha {
			t.Errorf("table alpha = %v, want %v", tbl.Alpha(), WalkTableAlpha)
		}
	}
}

// A build that fails must leave the node correct-and-slower, never fail the
// rebuild and never leave a half-built table behind. Without a seam to force
// the failure this path is unreachable, and a fallback no test ever runs is
// the M3-4 eviction bug repeating.
func TestWalkTableBuildFailureDegradesRatherThanFailingTheRebuild(t *testing.T) {
	n := seedWalkGraph(t)

	boom := errors.New("walk table: sampling failed")
	n.setWalkBuild(func(*index.Ring, uint64) (map[uint16]*index.WalkTable, error) { return nil, boom })

	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("a walk-table build failure failed the whole rebuild: %v", err)
	}
	settle(t, n)

	if got := n.SnapshotEdges(); got != 4 {
		t.Errorf("snapshot holds %d edges, want 4; the rebuild was rolled back by a cache failure", got)
	}
	if got := n.WalkTables(); got != 0 {
		t.Errorf("%d tables are published despite the build failing", got)
	}
	if err := n.walkTableErr(); !errors.Is(err, boom) {
		t.Errorf("walkTableErr = %v, want the build failure recorded for diagnosis", err)
	}

	// And the node still answers: the degrade is to slower, not to broken.
	n.setWalkBuild(nil)
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("the node could not rebuild again after a failed table build: %v", err)
	}
	settle(t, n)
	if n.WalkTables() == 0 {
		t.Error("the following rebuild, with the real builder restored, published no table")
	}
}

// A table belongs to the snapshot it was sampled from. A rebuild drops it
// immediately rather than letting it answer for a graph it has never seen.
func TestRebuildDropsThePreviousWalkTable(t *testing.T) {
	n := seedWalkGraph(t)

	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	settle(t, n)
	if n.WalkTables() == 0 {
		t.Fatal("no table after the first rebuild")
	}

	release := make(chan struct{})
	n.setWalkBuild(func(r *index.Ring, epoch uint64) (map[uint16]*index.WalkTable, error) {
		<-release
		return buildWalkTables(r, epoch)
	})
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := n.WalkTables(); got != 0 {
		t.Error("the previous snapshot's table survived a rebuild; it answers for a graph that no longer exists")
	}
	close(release)
	settle(t, n)
	if n.WalkTables() == 0 {
		t.Error("no table after the second rebuild")
	}
}

// walkEtypes reports the edge types the current snapshot holds out-runs for.
func walkEtypes(t *testing.T, n *Node) []uint16 {
	t.Helper()
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	if n.snapshot == nil {
		t.Fatal("no snapshot")
	}
	return n.snapshot.OutEtypes()
}

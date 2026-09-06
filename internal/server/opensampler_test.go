package server

import (
	"context"
	"testing"

	"triegraph/internal/kv"
)

// OpenSampler must build a working sampler over a node's live index stack
// and report the edge count r_max needs. No snapshot is built here, so
// this exercises the raw-fallback branch: EdgeCountSource must say so,
// honestly, rather than implying a deduplicated count it didn't compute.
func TestOpenSamplerOverALoadedNode(t *testing.T) {
	n, err := Open(Options{PID: 1, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("P", map[string]any{"id": 1})
		if err != nil {
			return err
		}
		b, err := w.Vertex("P", map[string]any{"id": 2})
		if err != nil {
			return err
		}
		if _, err := w.Vertex("P", map[string]any{"id": 3}); err != nil {
			return err
		}
		return w.Edge(a, "K", b)
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		t.Fatalf("OpenSampler: %v", err)
	}
	defer smp.Close()
	if m == 0 {
		t.Fatal("edge count = 0 after creating an edge")
	}
	if err := smp.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}
	if got := smp.EdgeCountSource(); got != "raw per-type counters (not deduplicated)" {
		t.Errorf("EdgeCountSource = %q, want the raw-fallback label (no snapshot loaded)", got)
	}
}

// With a snapshot loaded, OpenSampler must prefer the snapshot's
// deduplicated OutEdges over the raw counters, and EdgeCountSource must
// report that it did -- the primary path Equation 10's r_max formula
// actually wants, and the one the spec's autotune section calls out by
// name for its edge-count traps.
//
// The fixture writes the SAME (src, etype, dst) twice at two different seq
// values, which is the only way to make the two counts differ. That matters
// because the counts this test is named for are otherwise indistinguishable:
// Ring.Edges() is the raw number of builder Adds (one per adjacency row,
// parallel edges and all) and Ring.OutEdges() is the sum of deduplicated OUT
// run lengths. A one-edge fixture makes them equal, so the assertion would
// pass against either -- and Writer.Edge always writes seq=0, so no fixture
// built through the public ingest API can separate them at all. Hence the
// direct kv.Txn.SetEdgeOut below.
func TestOpenSamplerOverASnapshotUsesDeduplicatedOutEdges(t *testing.T) {
	n, err := Open(Options{PID: 1, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	var a, b uint64
	if err := n.Seed(func(w Writer) error {
		var err error
		if a, err = w.Vertex("P", map[string]any{"id": 1}); err != nil {
			return err
		}
		if b, err = w.Vertex("P", map[string]any{"id": 2}); err != nil {
			return err
		}
		return w.Edge(a, "K", b)
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// A parallel edge: same (src, etype, dst), different seq, so it is a
	// distinct adjacency row that the snapshot scan Adds separately and the
	// Ring then collapses into the one run entry it already had.
	eid, err := n.cat.EnsureEdgeType("K")
	if err != nil {
		t.Fatalf("edge type: %v", err)
	}
	if err := n.Write(func(x *kv.Txn) error {
		return x.SetEdgeOut(n.pid, a, eid, b, 1, nil)
	}); err != nil {
		t.Fatalf("write parallel edge: %v", err)
	}

	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("rebuild snapshot: %v", err)
	}

	n.snapMu.RLock()
	dedup := uint64(n.snapshot.OutEdges())
	n.snapMu.RUnlock()
	raw := uint64(n.SnapshotEdges())

	// Assert the fixture actually discriminates before asserting on m: if
	// these ever coincide again, every check below is vacuous.
	if dedup != 1 || raw != 2 {
		t.Fatalf("fixture did not separate the two counts: OutEdges = %d (want 1), "+
			"SnapshotEdges = %d (want 2)", dedup, raw)
	}

	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		t.Fatalf("OpenSampler: %v", err)
	}
	defer smp.Close()
	if err := smp.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}

	if m != dedup {
		t.Errorf("m = %d, want the snapshot's deduplicated OutEdges = %d", m, dedup)
	}
	if m == raw {
		t.Errorf("m = %d equals SnapshotEdges (the raw builder Add count): "+
			"OpenSampler is reporting the count the spec warns is not deduplicated", m)
	}
	if got := smp.EdgeCountSource(); got != "snapshot (deduplicated)" {
		t.Errorf("EdgeCountSource = %q, want the snapshot label", got)
	}
}

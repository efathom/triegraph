package server

import (
	"context"
	"testing"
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
func TestOpenSamplerOverASnapshotUsesDeduplicatedOutEdges(t *testing.T) {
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
		return w.Edge(a, "K", b)
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("rebuild snapshot: %v", err)
	}

	smp, m, err := n.OpenSampler(nil, 0)
	if err != nil {
		t.Fatalf("OpenSampler: %v", err)
	}
	defer smp.Close()
	if err := smp.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}

	want := uint64(n.SnapshotEdges())
	if m != want {
		t.Errorf("m = %d, want snapshot's OutEdges = %d", m, want)
	}
	if got := smp.EdgeCountSource(); got != "snapshot (deduplicated)" {
		t.Errorf("EdgeCountSource = %q, want the snapshot label", got)
	}
}

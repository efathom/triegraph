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

// A typed run must be sized by the types it will actually walk.
//
// snap.OutEdges() is a WHOLE-GRAPH count: it sums every OUT run in the
// Ring, across every edge type the snapshot carries. Handing that to FORA
// for a run restricted to one edge type makes m too large, so r_max =
// 1/sqrt(c*m*W) comes out too small and the push over-runs -- on exactly
// the typed fast path Decision 2 exists to make cheap. The per-type
// counters restricted to the requested types are the count that matches
// the sampler's own view of the graph.
//
// The fixture makes the two counts differ by a factor of 4, so an
// implementation that reached for OutEdges again fails on the number and
// not merely on the label.
func TestOpenSamplerOverASnapshotSizesATypedSubsetFromPerTypeCounters(t *testing.T) {
	n, err := Open(Options{PID: 1, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		var vs []uint64
		for i := 1; i <= 4; i++ {
			v, err := w.Vertex("P", map[string]any{"id": i})
			if err != nil {
				return err
			}
			vs = append(vs, v)
		}
		// One K edge, three L edges.
		if err := w.Edge(vs[0], "K", vs[1]); err != nil {
			return err
		}
		if err := w.Edge(vs[0], "L", vs[2]); err != nil {
			return err
		}
		if err := w.Edge(vs[0], "L", vs[3]); err != nil {
			return err
		}
		return w.Edge(vs[1], "L", vs[2])
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("rebuild snapshot: %v", err)
	}

	kid, err := n.cat.EnsureEdgeType("K")
	if err != nil {
		t.Fatalf("edge type: %v", err)
	}

	n.snapMu.RLock()
	whole := uint64(n.snapshot.OutEdges())
	n.snapMu.RUnlock()
	if whole != 4 {
		t.Fatalf("fixture: snapshot OutEdges = %d, want 4", whole)
	}

	smp, m, err := n.OpenSampler([]uint16{kid}, 0)
	if err != nil {
		t.Fatalf("OpenSampler: %v", err)
	}
	defer smp.Close()
	if err := smp.Err(); err != nil {
		t.Fatalf("sampler recorded: %v", err)
	}

	if m == whole {
		t.Errorf("m = %d is the whole-graph OutEdges: the typed subset was sized "+
			"against every edge type, not the one requested", m)
	}
	if m != 1 {
		t.Errorf("m = %d, want the 1 edge of type K", m)
	}
	// The per-type counters are RAW -- one bump per (src, etype, dst, seq)
	// adjacency row, no decrement path -- so the label must not claim the
	// deduplication OutEdges would have given.
	const want = "raw per-type counters for the requested types (not deduplicated)"
	if got := smp.EdgeCountSource(); got != want {
		t.Errorf("EdgeCountSource = %q, want %q", got, want)
	}
}

// Run yields every out-edge with its type -- an edge of each type is its
// own edge, unlike the deduplicated cursor union -- from the snapshot for
// a clean vertex and through the typed cursors for a dirty one, and is
// not called for a vertex with none.
func TestRunYieldsTypedEdgesFromSnapshotAndForDirtyVertices(t *testing.T) {
	n, err := Open(Options{PID: 1, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	var a, b, c uint64
	if err := n.Seed(func(w Writer) error {
		var err error
		if a, err = w.Vertex("P", map[string]any{"id": 1}); err != nil {
			return err
		}
		if b, err = w.Vertex("P", map[string]any{"id": 2}); err != nil {
			return err
		}
		if c, err = w.Vertex("P", map[string]any{"id": 3}); err != nil {
			return err
		}
		if err := w.Edge(a, "K", b); err != nil {
			return err
		}
		if err := w.Edge(a, "L", b); err != nil { // same neighbour, second type
			return err
		}
		return w.Edge(a, "L", c)
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	kID, _ := n.Catalog().EdgeTypeID("K")
	lID, _ := n.Catalog().EdgeTypeID("L")

	collect := func(smp *RingSampler, v uint64) (dsts []uint64, ets []uint16, called bool) {
		smp.Run(v, func(n int, at func(int) (uint64, uint16)) {
			called = true
			for i := 0; i < n; i++ {
				d, e := at(i)
				dsts = append(dsts, d)
				ets = append(ets, e)
			}
		})
		return
	}
	smp, _, err := n.OpenSampler(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	dsts, ets, _ := collect(smp, a)
	smp.Close()
	if len(dsts) != 3 || dsts[0] != b || ets[0] != kID || dsts[1] != b || ets[1] != lID || dsts[2] != c || ets[2] != lID {
		t.Fatalf("clean vertex: dsts %v types %v; want [b b c] as [K L L]", dsts, ets)
	}

	// A single-type sampler sees only that type.
	smp, _, _ = n.OpenSampler([]uint16{lID}, 0)
	dsts, _, _ = collect(smp, a)
	smp.Close()
	if len(dsts) != 2 {
		t.Errorf("typed sampler saw %v, want two L edges", dsts)
	}

	// Write after the snapshot: the vertex is dirty and the new edge must
	// show, through the cursors.
	if err := n.Write(func(x *kv.Txn) error {
		return x.SetEdgeLocal(1, a, kID, c, 0, nil)
	}); err != nil {
		t.Fatal(err)
	}
	smp, _, _ = n.OpenSampler(nil, 0)
	defer smp.Close()
	dsts, ets, _ = collect(smp, a)
	if len(dsts) != 4 || ets[0] != kID || ets[1] != kID || dsts[1] != c {
		t.Errorf("dirty vertex: dsts %v types %v; want the new K edge to c as well", dsts, ets)
	}
	if _, _, called := collect(smp, c); called {
		t.Error("Run called fn for a vertex with no out-edges")
	}
}

package server

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"triegraph/internal/analytics"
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

// --- read path ------------------------------------------------------------

// walkRing seeds a graph big enough for a walk to wander, rebuilds, and waits
// for the table.
func walkRingNode(t *testing.T) (*Node, []uint64) {
	t.Helper()
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })

	var vids []uint64
	if err := n.Seed(func(w Writer) error {
		for i := 0; i < 12; i++ {
			v, err := w.Vertex("Person", map[string]any{"i": int64(i)})
			if err != nil {
				return err
			}
			vids = append(vids, v)
		}
		// A ring plus a chord from every vertex to the one two ahead, so a
		// walk has a real choice at each step rather than a single path.
		for i := range vids {
			if err := w.Edge(vids[i], "KNOWS", vids[(i+1)%len(vids)]); err != nil {
				return err
			}
			if err := w.Edge(vids[i], "KNOWS", vids[(i+2)%len(vids)]); err != nil {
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
	settle(t, n)
	return n, vids
}

func knowsEtype(t *testing.T, n *Node) uint16 {
	t.Helper()
	ets := walkEtypes(t, n)
	if len(ets) != 1 {
		t.Fatalf("fixture has %d edge types, want 1", len(ets))
	}
	return ets[0]
}

func runFORA(t *testing.T, n *Node, src uint64, etypes []uint16, seed uint64, useTable bool) (map[uint64]float64, analytics.Result, *RingSampler) {
	t.Helper()
	smp, m, err := n.OpenSampler(etypes, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(smp.Close)
	cnt, err := n.VertexCount()
	if err != nil {
		t.Fatal(err)
	}
	// A live-only run hides the sampler's WalkSampler implementation rather
	// than nilling its table, so FORA takes the path it takes when no walk
	// table exists anywhere -- SampleWalk is never called at all. A reference
	// that still went through SampleWalk on every miss would share whatever
	// that miss did to rng, and could not tell a miss that draws from one
	// that does not.
	var arg analytics.NeighborSampler = smp
	if !useTable {
		arg = liveOnly{smp}
	}
	est, res := analytics.FORA(arg, src, cnt, m, analytics.SSPPRConfig{Alpha: WalkTableAlpha},
		rand.New(rand.NewPCG(seed, 0xf0ba)))
	if err := smp.Err(); err != nil {
		t.Fatal(err)
	}
	if est == nil {
		t.Fatal("FORA returned no estimate")
	}
	return est, res, smp
}

// A clean partition serves its walks from the table, and the estimate it
// produces agrees with a live-only run over the same graph.
//
// The agreement is statistical, not exact: the table's endpoints were drawn
// from a different RNG stream at build time, so the two runs sample the same
// distribution rather than replaying the same walks. A table that agreed
// EXACTLY would mean it was not being used.
func TestWalkTableServesACleanPartition(t *testing.T) {
	n, vids := walkRingNode(t)
	et := knowsEtype(t, n)

	tabled, res, smp := runFORA(t, n, vids[0], []uint16{et}, 1, true)
	t.Logf("walks=%d tabled=%d hits=%d misses=%d",
		res.Walks, res.TabledWalks, smp.WalkTableHits(), smp.WalkTableMisses())

	if res.TabledWalks == 0 {
		t.Fatal("no walk was served from the table on a partition with no writes since its rebuild")
	}
	if smp.WalkTableHits() != res.TabledWalks {
		t.Errorf("WalkTableHits = %d but FORA counted %d tabled walks; the counters disagree",
			smp.WalkTableHits(), res.TabledWalks)
	}

	live, liveRes, _ := runFORA(t, n, vids[0], []uint16{et}, 1, false)
	if liveRes.TabledWalks != 0 {
		t.Fatal("the live-only reference was served from the table")
	}
	for _, v := range vids {
		if math.Abs(tabled[v]-live[v]) > 0.05 {
			t.Errorf("vertex %d: table-served %.4f, live-only %.4f", v, tabled[v], live[v])
		}
	}
}

// THE fallback test. A write since the rebuild retires the table, every walk
// goes live, and the answer must be EXACTLY the one a live-only run gives.
//
// Exactly, not approximately, and that is the point. FORA's walk phase is
// bit-reproducible from its seed, so a fallback that really is the live walk
// produces the identical estimate -- which also pins SampleWalk's contract
// that a miss consumes nothing from rng. A miss that drew first would shift
// every subsequent walk and this comparison would drift, on a graph that
// merely lacked a usable cache.
//
// The miss path is asserted to have RUN, not merely to exist: a fallback no
// test ever executes is the shape of bug M3-4's reviews found twice.
func TestStaleWalkTableFallsThroughToLiveWalks(t *testing.T) {
	n, vids := walkRingNode(t)
	et := knowsEtype(t, n)

	// Mutate the partition. The snapshot and its table now describe a graph
	// that no longer exists.
	if err := n.Seed(func(w Writer) error {
		v, err := w.Vertex("Person", map[string]any{"i": int64(99)})
		if err != nil {
			return err
		}
		return w.Edge(vids[3], "KNOWS", v)
	}); err != nil {
		t.Fatal(err)
	}
	if n.DirtyVertices() == 0 {
		t.Fatal("the write left no dirty vertices; the fixture cannot go stale")
	}

	stale, staleRes, staleSmp := runFORA(t, n, vids[0], []uint16{et}, 7, true)
	t.Logf("after the write: walks=%d tabled=%d hits=%d misses=%d dirty=%d",
		staleRes.Walks, staleRes.TabledWalks, staleSmp.WalkTableHits(),
		staleSmp.WalkTableMisses(), n.DirtyVertices())

	if staleRes.TabledWalks != 0 {
		t.Errorf("%d walks were served from a table sampled before the write", staleRes.TabledWalks)
	}
	if staleSmp.WalkTableMisses() == 0 {
		t.Fatal("the miss path never ran; the fallback is present but unexercised")
	}
	if staleSmp.WalkTableHits() != 0 {
		t.Errorf("%d table hits on a drifted partition", staleSmp.WalkTableHits())
	}

	// The same run with the table removed entirely: same graph, same seed.
	live, liveRes, _ := runFORA(t, n, vids[0], []uint16{et}, 7, false)
	if liveRes.TabledWalks != 0 {
		t.Fatal("the live-only reference was served from the table")
	}
	if len(stale) != len(live) {
		t.Fatalf("the fallback produced %d scores, the live-only run %d", len(stale), len(live))
	}
	for v, want := range live {
		if got := stale[v]; got != want {
			t.Errorf("vertex %d: fallback %v, live-only %v — the fallback is not the live walk", v, got, want)
		}
	}
}

// liveOnly hides a sampler's WalkSampler implementation. Embedding the
// narrower interface is the whole mechanism: FORA's type assertion fails, so
// it walks live without ever consulting a table.
type liveOnly struct{ analytics.NeighborSampler }

// A bench measures the served path, not the build that precedes it, so it
// needs to wait for the build however long it takes -- on ogbn-products the
// table build outlasts any fixed cap -- and to give up only on its context.
func TestWaitWalkTablesReturnsWhenTheBuildFinishesOrTheContextEnds(t *testing.T) {
	n := seedWalkGraph(t)

	// Nothing in flight: returns at once.
	if err := n.WaitWalkTables(context.Background()); err != nil {
		t.Fatalf("WaitWalkTables with no build in flight: %v", err)
	}

	release := make(chan struct{})
	n.setWalkBuild(func(r *index.Ring, epoch uint64) (map[uint16]*index.WalkTable, error) {
		<-release
		return buildWalkTables(r, epoch)
	})
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The build is blocked: the wait ends with the context, not the build.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := n.WaitWalkTables(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitWalkTables on a blocked build = %v, want the context's deadline", err)
	}
	if got := n.WalkTables(); got != 0 {
		t.Fatalf("%d walk tables while the build is still blocked", got)
	}

	close(release)
	if err := n.WaitWalkTables(context.Background()); err != nil {
		t.Fatalf("WaitWalkTables after the build was released: %v", err)
	}
	if got := n.WalkTables(); got != 1 {
		t.Fatalf("%d walk tables after WaitWalkTables returned, want 1", got)
	}
}

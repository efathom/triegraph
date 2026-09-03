package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/pie"
	"triegraph/internal/server"
)

// noRouteResolver is a minimal server.OwnerResolver stub for these
// storage-layer tests: they exercise OpenFragment's read-barrier and
// range-ownership behavior, not owner resolution, so every lookup simply
// fails as "no route" — the same answer OwnerOf gave before the directory
// was wired in. The end-to-end test against a real PD directory is a later
// task, not this one.
type noRouteResolver struct{}

func (noRouteResolver) OwnerOf(vid uint64) (pie.PartitionID, error) {
	return 0, errors.New("noRouteResolver: no route configured in this test")
}

// The barrier must run before the snapshot is read. ts_read comes from PD
// FIRST, then OpenFragment calls ReadBarrier: because ts_read was taken
// before the barrier, everything committed at or below it was committed
// before the barrier was issued, so the barrier's guarantee covers it.
// Without that ordering a fragment can read a replica that has not applied
// commits its snapshot should contain — a silently short answer, the same
// failure class as a lost update.
//
// This also exercises ruling R14: Owns is a range test, not a materialised
// set. Two partitions are started so partition 1's range is genuinely
// narrower than the whole keyspace, and the vertex used to prove "not
// owned" is never written anywhere — it is simply a vid outside partition
// 1's range boundary, which is exactly what a range test should reject
// without touching storage.
func TestOpenFragmentBarriersBeforeReading(t *testing.T) {
	c := Start(t, 3, 2)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const etype = uint16(7)

	leader1 := c.Leader(1)
	if leader1 == nil {
		t.Fatal("partition 1 has no leader")
	}

	a, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex a: %v", err)
	}
	sib, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex sib: %v", err)
	}
	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, a, []uint16{etype}); err != nil {
			return err
		}
		if err := x.CreateVertex(1, sib, []uint16{etype}); err != nil {
			return err
		}
		return x.SetEdgeLocal(1, a, etype, sib, 0, nil)
	}); err != nil {
		t.Fatalf("create vertices and edge: %v", err)
	}

	rng, err := leader1.Range(1)
	if err != nil {
		t.Fatalf("range of partition 1: %v", err)
	}
	if rng.Hi == ^uint64(0) {
		t.Fatal("partition 1's range was not narrowed by the two-partition split; test setup is wrong")
	}
	notOwned := rng.Hi // half-open range: Hi itself is the first excluded vid

	// ts_read is taken from PD BEFORE OpenFragment is called — see the
	// correctness argument in fragment.go's doc comment.
	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}

	src := exec.NewKVCursorSource(leader1.Store(), 0, 1, []uint16{etype})
	defer src.Close()

	frag, err := server.OpenFragment(ctx, leader1, src, pie.PartitionID(1), ts, noRouteResolver{})
	if err != nil {
		t.Fatal(err)
	}

	if frag.Partition() != 1 {
		t.Errorf("Partition() = %d, want 1", frag.Partition())
	}
	if !frag.Owns(a) {
		t.Errorf("fragment does not own vertex %d, which partition 1 holds", a)
	}
	if frag.Owns(notOwned) {
		t.Errorf("fragment owns vertex %d, which is outside partition 1's range [%d,%d)",
			notOwned, rng.Lo, rng.Hi)
	}
	if owner, known := frag.OwnerOf(notOwned); known {
		t.Errorf("OwnerOf(%d) = (%d, true); noRouteResolver always fails, want (_, false)",
			notOwned, owner)
	}
	// noRouteResolver's failure must be recorded, not swallowed as a plain
	// "not owned" — see storeFragment.OwnerOf's doc comment on why a
	// resolver failure is a sticky error, not a false answer.
	if frag.Err() == nil {
		t.Error("Err() = nil after a failed OwnerOf lookup, want the resolver's failure recorded")
	}

	seen := map[uint64]bool{}
	frag.Vertices(func(v uint64) bool {
		seen[v] = true
		return true
	})
	if !seen[a] || !seen[sib] {
		t.Errorf("Vertices() = %v, want it to include %d and %d", seen, a, sib)
	}

	if d := frag.Graph().OutDegree(a); d != 1 {
		t.Errorf("OutDegree(%d) = %d, want 1", a, d)
	}
	var neighbors []uint64
	frag.Graph().OutNeighbors(a, func(w uint64) bool {
		neighbors = append(neighbors, w)
		return true
	})
	if len(neighbors) != 1 || neighbors[0] != sib {
		t.Errorf("OutNeighbors(%d) = %v, want [%d]", a, neighbors, sib)
	}
}

// R5 replaces the brief's "disable the barrier and confirm the test still
// passes" step, which verifies nothing (a quiescent cluster never shows the
// difference). Instead this asserts something the gate actually promises:
// a fragment opened without a read timestamp has no snapshot to speak of,
// and OpenFragment must refuse it outright rather than silently barrier
// against "no timestamp in particular".
func TestOpenFragmentRejectsZeroReadTimestamp(t *testing.T) {
	c := Start(t, 3, 1)
	leader := c.Leader(1)
	if leader == nil {
		t.Fatal("partition 1 has no leader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	src := exec.NewKVCursorSource(leader.Store(), 0, 1, []uint16{7})
	defer src.Close()

	_, err := server.OpenFragment(ctx, leader, src, pie.PartitionID(1), 0, noRouteResolver{})
	if err == nil {
		t.Fatal("OpenFragment(tsRead=0) succeeded, want a rejection")
	}
	t.Logf("rejected as expected: %v", err)
}

// pdOwnerResolver resolves a boundary vertex's owner through a snapshot of
// the PD directory. This is the production path, not a second lookup
// invented for the test: internal/server/distributed.go's pdLocator.Locate
// calls this exact same Directory.Route to place a live query's remote
// hops, and its doc comment explains why a SNAPSHOT (not a live client) is
// the right shape — every lookup in one PIE run must agree on one view of
// the world, the same way one query's hops must.
//
// That precedent is accurate but not the whole story for a production
// resolver, and this comment is test-only code, not a template to copy
// verbatim into the next milestone's run driver: a query's hops span
// milliseconds, but a PIE run spans supersteps over whole partitions, which
// can run far longer. internal/pd/client.go documents this codebase's own
// history with exactly this mistake applied to a longer-lived caller — a
// directory fetched once and cached for the life of the client, so "a split
// therefore went unnoticed forever". This test's run is short and the
// directory is internally consistent for its whole duration, so the
// snapshot is fine here. A production resolver used across a real PIE run
// needs either a bound on how long the run may take relative to the
// directory's staleness, or an epoch recheck partway through — not an
// unconditionally pinned snapshot borrowed from a much shorter-lived caller.
type pdOwnerResolver struct{ dir *pd.Directory }

func (r pdOwnerResolver) OwnerOf(vid uint64) (pie.PartitionID, error) {
	p, err := r.dir.Route(vid)
	if err != nil {
		return 0, err
	}
	return pie.PartitionID(p.ID), nil
}

// TestPieRunOverStorage is the end-to-end proof this milestone is really
// after: a PIE run over REAL storage, across a REAL partition boundary,
// with owners resolved through a REAL PD directory — not the in-memory
// fixtures every other pie test uses, which supply their own ownerOf map
// and so cannot tell a wired resolver from an unwired one.
//
// Before storeFragment.OwnerOf was wired to a resolver, a multi-partition
// run like this one converged immediately: every boundary lookup answered
// "not owned", every boundary message was silently dropped (see maxid.go's
// spread, which does nothing when OwnerOf's ok is false), and each
// partition settled on its own local maximum. If that per-partition
// maximum happened to also be the graph's actual maximum -- which it is
// NOT here, on purpose -- every vertex would still land on the "right"
// value and a test that checked only Values would pass against that
// completely broken code. That is why res.Messages == 0 is a t.Fatal
// below, not a soft check: it is the one signal that distinguishes "the
// boundary was actually crossed" from "the partitions never needed to talk
// and got lucky".
//
// The fixture is a 3-cycle straddling the boundary: A (partition 1) -> B
// (partition 2) -> C (partition 2) -> A. A->B and C->A are genuine
// cross-partition edges (their forward and reverse halves are written to
// different partitions, which is only possible when they really do belong
// to different partitions -- see kv.Txn.SetEdgeOut's doc comment); B->C is
// local. So this run cannot converge without at least two boundary
// messages, and the whole cycle is one connected component, so MaxID must
// carry the same value -- the largest of the three vertex ids -- to every
// vertex in it.
func TestPieRunOverStorage(t *testing.T) {
	const etype = uint16(9)
	const parts = 2

	c := Start(t, 3, parts)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}

	leader1 := c.Leader(1)
	leader2 := c.Leader(2)
	if leader1 == nil || leader2 == nil {
		t.Fatal("both partitions need a leader")
	}

	// Allocate through cluster.Node.NextVertexID (not kv.Txn's), which reads
	// each partition's OWN replicated range record and allocates inside it
	// (kv.Txn.NextVertexIDIn) -- so `a` genuinely falls in partition 1's
	// range and `b`, `c` genuinely fall in partition 2's, per ShardBounds.
	// kv.Txn.NextVertexID counts from 1 regardless of range and would place
	// every id in partition 1's range regardless of which partition asked,
	// which is exactly the bug this test must not have.
	a, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex a: %v", err)
	}
	b, err := leader2.NextVertexID(ctx, 2)
	if err != nil {
		t.Fatalf("allocate vertex b: %v", err)
	}
	cVid, err := leader2.NextVertexID(ctx, 2)
	if err != nil {
		t.Fatalf("allocate vertex c: %v", err)
	}

	// Confirm the placement actually straddles the boundary rather than
	// hoping ShardBounds and NextVertexID agree by construction.
	rng1, err := leader1.Range(1)
	if err != nil {
		t.Fatalf("range of partition 1: %v", err)
	}
	rng2, err := leader2.Range(2)
	if err != nil {
		t.Fatalf("range of partition 2: %v", err)
	}
	if !rng1.Contains(a) {
		t.Fatalf("vertex a=%d is not in partition 1's range [%d,%d); test setup is wrong",
			a, rng1.Lo, rng1.Hi)
	}
	if !rng2.Contains(b) || !rng2.Contains(cVid) {
		t.Fatalf("vertices b=%d, c=%d are not both in partition 2's range [%d,%d); test setup is wrong",
			b, cVid, rng2.Lo, rng2.Hi)
	}

	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, a, []uint16{7})
	}); err != nil {
		t.Fatalf("create vertex a: %v", err)
	}
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		if err := x.CreateVertex(2, b, []uint16{7}); err != nil {
			return err
		}
		return x.CreateVertex(2, cVid, []uint16{7})
	}); err != nil {
		t.Fatalf("create vertices b, c: %v", err)
	}

	// A -> B crosses partition 1 -> 2: the forward half (owned by src=A)
	// goes to partition 1, the reverse half (owned by dst=B) to partition 2.
	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		return x.SetEdgeOut(1, a, etype, b, 0, nil)
	}); err != nil {
		t.Fatalf("seed out-edge a->b: %v", err)
	}
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		return x.SetEdgeIn(2, b, etype, a, 0)
	}); err != nil {
		t.Fatalf("seed in-edge a->b: %v", err)
	}

	// B -> C is local to partition 2: both halves in one call.
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		return x.SetEdgeLocal(2, b, etype, cVid, 0, nil)
	}); err != nil {
		t.Fatalf("seed edge b->c: %v", err)
	}

	// C -> A crosses partition 2 -> 1: the forward half (owned by src=C)
	// goes to partition 2, the reverse half (owned by dst=A) to partition 1.
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		return x.SetEdgeOut(2, cVid, etype, a, 0, nil)
	}); err != nil {
		t.Fatalf("seed out-edge c->a: %v", err)
	}
	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		return x.SetEdgeIn(1, a, etype, cVid, 0)
	}); err != nil {
		t.Fatalf("seed in-edge c->a: %v", err)
	}

	// wantMax is derived from what NextVertexID actually returned, not
	// assumed from ShardBounds's arithmetic -- so a change to how ids are
	// allocated cannot silently change what "correct" means here.
	wantMax := a
	if b > wantMax {
		wantMax = b
	}
	if cVid > wantMax {
		wantMax = cVid
	}

	// ts_read comes from PD before OpenFragment, per its doc comment's
	// ordering argument.
	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}

	// One directory snapshot, shared by both fragments -- the same
	// "everyone in this run agrees on one view of the world" argument
	// pdLocator makes for a single query's hops.
	dir, err := p.Client().RefreshDirectory(ctx)
	if err != nil {
		t.Fatalf("refresh directory: %v", err)
	}
	resolver := pdOwnerResolver{dir: dir}

	src1 := exec.NewKVCursorSource(leader1.Store(), 0, 1, []uint16{etype})
	defer src1.Close()
	src2 := exec.NewKVCursorSource(leader2.Store(), 0, 2, []uint16{etype})
	defer src2.Close()

	frag1, err := server.OpenFragment(ctx, leader1, src1, pie.PartitionID(1), ts, resolver)
	if err != nil {
		t.Fatalf("open fragment 1: %v", err)
	}
	frag2, err := server.OpenFragment(ctx, leader2, src2, pie.PartitionID(2), ts, resolver)
	if err != nil {
		t.Fatalf("open fragment 2: %v", err)
	}

	x := pie.NewInProc[uint64]([]pie.PartitionID{1, 2})
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50}).
		Run(ctx, pie.MaxID{}, []pie.FragmentView{frag1, frag2}, x.For, x.Release)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	t.Logf("Messages=%d Supersteps=%d wantMax=%d (a=%d b=%d c=%d)",
		res.Messages, res.Supersteps, wantMax, a, b, cVid)

	// 1. Every vertex reaches its component maximum.
	for _, v := range []uint64{a, b, cVid} {
		if res.Values[v] != wantMax {
			t.Errorf("vertex %d = %d, want %d", v, res.Values[v], wantMax)
		}
	}
	// 2. And boundary messages were actually emitted:
	if res.Messages == 0 {
		t.Fatal("Messages = 0: no boundary message crossed, so the run was partition-local")
	}
}

package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/pie"
	"triegraph/internal/pie/algo"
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
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}]([]pie.PartitionID{1, 2})).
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

// TestWCCAcrossPartitionBoundary is TestPieRunOverStorage's fixture run
// through algo.WCC instead of MaxID: the same real cluster, the same real PD
// directory, the same 3-cycle straddling the partition boundary (A on
// partition 1; B, C on partition 2; A->B and C->A cross the boundary, B->C is
// local) -- see that test's doc comment for why this placement genuinely
// forces at least two boundary messages rather than merely hoping for one.
//
// WCC, not MaxID, is deliberately the algorithm here: its labels ARE vertex
// ids (S = uint64, exact), so this is the one built-in algorithm that
// exercises the value type the generics exist for, on real storage, across a
// real boundary.
//
// ShardBounds gives partition 1 the LOW half of the keyspace and partition 2
// the HIGH half (see ShardBounds's doc comment), so a=partition1's vertex is
// always numerically smaller than b, c=partition2's vertices, regardless of
// allocation order. That placement is what makes the Messages>0 assertion
// below load-bearing rather than decorative: WCC labels a component by its
// SMALLEST id, and B->C is a real local edge, so even with every boundary
// message silently dropped (the pre-owner-resolution bug this milestone
// fixed), partition 2 alone would already converge -- incorrectly -- to a
// consistent shared label of min(b, c) for both b and c, agreeing with each
// other while being wrong. Checking res.Values against the true component
// label (wantMin = min(a, b, c) = a, forced by the range split above) catches
// that: b and c would read min(b, c), not a, under the bug. A test that
// checked only "do b and c agree with each other" would pass against that
// exact failure.
func TestWCCAcrossPartitionBoundary(t *testing.T) {
	const etype = uint16(11)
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

	// Placed deliberately, not hoped for: leader1.Range(1)/leader2.Range(2)
	// below confirm a, b, cVid actually straddle the boundary c.Partitions()
	// reports, rather than trusting NextVertexID and ShardBounds to agree by
	// construction.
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
	if len(c.Partitions()) != parts {
		t.Fatalf("cluster reports %d partitions, want %d", len(c.Partitions()), parts)
	}

	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, a, []uint16{etype})
	}); err != nil {
		t.Fatalf("create vertex a: %v", err)
	}
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		if err := x.CreateVertex(2, b, []uint16{etype}); err != nil {
			return err
		}
		return x.CreateVertex(2, cVid, []uint16{etype})
	}); err != nil {
		t.Fatalf("create vertices b, c: %v", err)
	}

	// A -> B crosses partition 1 -> 2.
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

	// B -> C is local to partition 2.
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		return x.SetEdgeLocal(2, b, etype, cVid, 0, nil)
	}); err != nil {
		t.Fatalf("seed edge b->c: %v", err)
	}

	// C -> A crosses partition 2 -> 1.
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

	// wantMin is derived from what NextVertexID actually returned, not
	// assumed from ShardBounds's arithmetic.
	wantMin := a
	if b < wantMin {
		wantMin = b
	}
	if cVid < wantMin {
		wantMin = cVid
	}

	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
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
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}]([]pie.PartitionID{1, 2})).
		Run(ctx, algo.WCC{}, []pie.FragmentView{frag1, frag2}, x.For, x.Release)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	t.Logf("Messages=%d Supersteps=%d wantMin=%d (a=%d b=%d c=%d)",
		res.Messages, res.Supersteps, wantMin, a, b, cVid)

	// 1. Every vertex in the component agrees on the true component label.
	for _, v := range []uint64{a, b, cVid} {
		if res.Values[v] != wantMin {
			t.Errorf("vertex %d = %d, want %d", v, res.Values[v], wantMin)
		}
	}
	// 2. And boundary messages were actually emitted -- see the doc comment
	// above for why this, not the Values check, is what actually catches a
	// dropped boundary here.
	if res.Messages == 0 {
		t.Fatal("Messages = 0: no boundary message crossed, so the run was partition-local")
	}
}

// failingCursorSource wraps a real exec.CursorSource and forces every Out and
// In cursor for one chosen vertex to fail, instead of returning neighbours.
//
// This exists to close an evidence gap TestPieRunOverStorage's Messages > 0
// assertion has had since it was written (PR #26's review): that assertion
// has never been observed failing. The only way it COULD fail is a fragment
// error aborting the run before Messages is even counted (Runtime checks
// FragmentView.Err after PEval and every IncEval), and the one path PR #26
// established into storeFragment.err -- OwnerOf's resolver failure -- always
// takes that abort-before-counting route, so it can never demonstrate "the
// run reports the recorded error instead of a silent wrong answer" in a way
// this suite can watch happen. cursorGraph's recordErr (server/fragment.go)
// opened a second path: a cursor failure. Unlike a resolver failure, a
// cursor failure needs no boundary edge and no OwnerResolver at all -- it
// fires on any vertex's own adjacency scan, local or not, which is exactly
// what makes it reachable here without reinventing OwnerOf's mechanism.
type failingCursorSource struct {
	src     *exec.KVCursorSource
	failVID uint64
	err     error
}

func (s failingCursorSource) Out(vid uint64) index.Cursor {
	if vid == s.failVID {
		return index.NewErrCursor(s.err)
	}
	return s.src.Out(vid)
}

func (s failingCursorSource) In(vid uint64) index.Cursor {
	if vid == s.failVID {
		return index.NewErrCursor(s.err)
	}
	return s.src.In(vid)
}

func (s failingCursorSource) Close() { s.src.Close() }

// TestPieRunSurfacesCursorFailure is the test that finally observes the
// Messages > 0 assertion's failure path: a two-partition WCC run, identical
// in shape to TestWCCAcrossPartitionBoundary, except partition 1's cursor
// source is wrapped to fail on vertex a's own adjacency scan.
//
// WCC's propagate (algo/wcc.go) opens an Out and an In cursor for every
// vertex it starts from, including a itself, during PEval -- before any
// boundary message could possibly matter. That failure is recorded on
// frag1.err (cursorGraph.recordErr, server/fragment.go), and Runtime checks
// FragmentView.Err right after PEval, so the run must abort there with the
// recorded error, not silently proceed to a partition-local answer with
// Messages == 0.
func TestPieRunSurfacesCursorFailure(t *testing.T) {
	const etype = uint16(13)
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

	a, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex a: %v", err)
	}
	b, err := leader2.NextVertexID(ctx, 2)
	if err != nil {
		t.Fatalf("allocate vertex b: %v", err)
	}

	rng1, err := leader1.Range(1)
	if err != nil {
		t.Fatalf("range of partition 1: %v", err)
	}
	if !rng1.Contains(a) {
		t.Fatalf("vertex a=%d is not in partition 1's range [%d,%d); test setup is wrong",
			a, rng1.Lo, rng1.Hi)
	}

	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, a, []uint16{etype})
	}); err != nil {
		t.Fatalf("create vertex a: %v", err)
	}
	if err := leader2.Write(ctx, 2, func(x *kv.Txn) error {
		return x.CreateVertex(2, b, []uint16{etype})
	}); err != nil {
		t.Fatalf("create vertex b: %v", err)
	}

	// A boundary edge, so this exercises the same shape of run the milestone
	// is otherwise proving works -- the failure here is the cursor, not the
	// boundary crossing.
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

	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	dir, err := p.Client().RefreshDirectory(ctx)
	if err != nil {
		t.Fatalf("refresh directory: %v", err)
	}
	resolver := pdOwnerResolver{dir: dir}

	wantErr := errors.New("injected: cursor for vertex a refuses to open")
	src1 := failingCursorSource{
		src:     exec.NewKVCursorSource(leader1.Store(), 0, 1, []uint16{etype}),
		failVID: a,
		err:     wantErr,
	}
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
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}]([]pie.PartitionID{1, 2})).
		Run(ctx, algo.WCC{}, []pie.FragmentView{frag1, frag2}, x.For, x.Release)

	if err == nil {
		t.Fatalf("run succeeded with res=%+v, want the injected cursor failure to abort "+
			"the run instead of silently returning a partition-local answer", res)
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("run error = %v, want it to wrap the injected cursor failure %v", err, wantErr)
	}
	// This is the evidence TestPieRunOverStorage's Messages > 0 assertion has
	// been missing since PR #26: proof that a real failure on real storage
	// surfaces as a reported error, not as Messages == 0 with a
	// partition-local answer that looks like a clean fixpoint.
	t.Logf("observed failure (the evidence the Messages>0 assertion has lacked since PR #26): %v", err)
}

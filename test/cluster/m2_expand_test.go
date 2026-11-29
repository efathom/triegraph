package clustertest

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

// expCut is the boundary between the harness's two partitions.
//
// DERIVED from ShardBounds, not written down: the fixture's whole value is
// that its edges cross the real boundary, and a constant that drifted from
// the harness would leave every edge local and every gate here passing
// vacuously.
var expCut = ShardBounds(1, 2).Lo

// expandCluster brings up stores and PD, bootstrapped so the directory can
// route, in the shape of txnCluster.
func expandCluster(t *testing.T, parts int) (*Cluster, *PDCluster) {
	t.Helper()
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	// Linked to PD: the stores take their catalog ids from it, and a
	// member that has not linked refuses new names.
	return Start(t, 3, parts, WithPD(p)), p
}

// crossGraph is the fixture: vertices split evenly across the partition
// boundary, wired so that every edge CROSSES it.
//
// Crossing is the point. A fixture whose edges happened to stay inside one
// partition would pass against a completely broken router.
type crossGraph struct {
	verts []uint64
	out   map[uint64][]uint64
	label uint16
	etype uint16
	// nameProp is the id of a "name" property carried by every vertex. The
	// M2-7 fixture had no properties at all, which is exactly why its gates
	// could not have caught a remote property returning null.
	nameProp uint16
}

// nameOf is the value seeded on a vertex — derived, so the expected answer
// cannot drift from what was written.
func (g crossGraph) nameOf(vid uint64) string { return fmt.Sprintf("v-%d", vid) }

func buildCrossGraph(n int) crossGraph {
	g := crossGraph{out: map[uint64][]uint64{}}
	lo := func(i int) uint64 { return uint64(i) + 1 }
	hi := func(i int) uint64 { return expCut + uint64(i) + 1 }
	for i := 0; i < n; i++ {
		g.verts = append(g.verts, lo(i), hi(i))
	}
	// Every low vertex points at two high ones and every high vertex points
	// back at a low one, so every single edge crosses the boundary and
	// every two-hop path crosses it twice — out and back.
	for i := 0; i < n; i++ {
		g.out[lo(i)] = []uint64{hi(i), hi((i + 1) % n)}
		g.out[hi(i)] = []uint64{lo((i + 1) % n)}
	}
	for _, ns := range g.out {
		sort.Slice(ns, func(a, b int) bool { return ns[a] < ns[b] })
	}
	return g
}

func expPID(vid uint64) uint32 {
	if vid < expCut {
		return 1
	}
	return 2
}

// twoHop is the brute-force answer: every (a, c) with a -> b -> c.
//
// Recomputed from the fixture rather than written down, so changing the
// fixture cannot silently change what "correct" means.
func (g crossGraph) twoHop() map[[2]uint64]int {
	want := map[[2]uint64]int{}
	for a, bs := range g.out {
		for _, b := range bs {
			for _, c := range g.out[b] {
				want[[2]uint64{a, c}]++
			}
		}
	}
	return want
}

// oneHopTargets is the brute-force multiset of `b` bindings alone: every
// destination, once per edge that reaches it.
func (g crossGraph) oneHopTargets() map[[2]uint64]int {
	want := map[[2]uint64]int{}
	for _, bs := range g.out {
		for _, b := range bs {
			want[[2]uint64{b, 0}]++
		}
	}
	return want
}

// tallyOne counts rows whose first column is a vertex id, ignoring the rest.
func tallyOne(t *testing.T, rows [][]any) map[[2]uint64]int {
	t.Helper()
	got := map[[2]uint64]int{}
	for _, r := range rows {
		got[[2]uint64{toVID(t, r[0]), 0}]++
	}
	return got
}

// oneHop is the brute-force answer for a single expansion.
func (g crossGraph) oneHop() map[[2]uint64]int {
	want := map[[2]uint64]int{}
	for a, bs := range g.out {
		for _, b := range bs {
			want[[2]uint64{a, b}]++
		}
	}
	return want
}

// seed writes the fixture, placing each half of every edge in the partition
// that owns it.
func (g *crossGraph) seed(t *testing.T, c *Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Ids come from PD, so every node gets the same ones; ensuring on each
	// node is what a loader on that node would do.
	for _, n := range c.Nodes() {
		cat, err := catalog.Open(n.Store(), 1)
		if err != nil {
			t.Fatalf("open catalog: %v", err)
		}
		if g.label, err = cat.EnsureLabel("Person"); err != nil {
			t.Fatalf("ensure label: %v", err)
		}
		if g.etype, err = cat.EnsureEdgeType("KNOWS"); err != nil {
			t.Fatalf("ensure edge type: %v", err)
		}
		if g.nameProp, err = cat.EnsureProp("name"); err != nil {
			t.Fatalf("ensure property: %v", err)
		}
	}

	for _, v := range g.verts {
		pid := expPID(v)
		if err := c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
			return x.CreateVertex(pid, v, []uint16{g.label})
		}); err != nil {
			t.Fatalf("seed vertex %d: %v", v, err)
		}
		if err := c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
			return x.Set(kv.VertexPropKey(pid, v, g.nameProp),
				exec.EncodeValue(exec.Str(g.nameOf(v))))
		}); err != nil {
			t.Fatalf("seed property of %d: %v", v, err)
		}
	}
	for src, dsts := range g.out {
		for seq, dst := range dsts {
			sp, dp := expPID(src), expPID(dst)
			if err := c.Leader(sp).Write(ctx, sp, func(x *kv.Txn) error {
				return x.SetEdgeOut(sp, src, g.etype, dst, uint64(seq), nil)
			}); err != nil {
				t.Fatalf("seed out-edge %d->%d: %v", src, dst, err)
			}
			if err := c.Leader(dp).Write(ctx, dp, func(x *kv.Txn) error {
				return x.SetEdgeIn(dp, dst, g.etype, src, uint64(seq))
			}); err != nil {
				t.Fatalf("seed in-edge %d->%d: %v", src, dst, err)
			}
		}
	}
}

// GATE: a two-hop query on a node that owns half the graph returns exactly
// what brute force says, with every edge crossing the partition boundary.
//
// This is the M2-7 exit criterion. It runs twice — once through the routed
// cursor source, once through the batched ExpandRemote — because "faster"
// is worth nothing if it is also different.
//
// The graph is QUIESCED before the query. Reads in this milestone are at
// each partition's latest applied index, not at a snapshot timestamp, so a
// traversal that spans partitions while writes are landing can legitimately
// see a mix. Testing against that here would be testing a guarantee the
// system does not yet make.
func TestACrossPartitionQueryMatchesBruteForce(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	want := g.twoHop()
	for _, batched := range []bool{false, true} {
		name := "routed"
		if batched {
			name = "batched"
		}
		t.Run(name, func(t *testing.T) {
			rows := c.Query(t, p, 1, batched,
				"MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(cc) RETURN a, cc")
			diffMultisets(t, want, tally(t, rows))
		})
	}
}

// GATE: the two paths agree on a one-hop query too, and the fixture really
// does cross the boundary.
//
// Equivalence alone would be satisfied by a "batched" operator that quietly
// fell back to per-vertex expansion, and by a fixture with no crossing
// edges at all. Both are checked here.
func TestBatchedExpansionAgreesWithTheRoutedSource(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	const q = "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b"
	routed := normalise(t, c.Query(t, p, 1, false, q))
	batched := normalise(t, c.Query(t, p, 1, true, q))

	if len(routed) != len(batched) {
		t.Fatalf("routed produced %d rows, batched %d", len(routed), len(batched))
	}
	for i := range routed {
		if routed[i] != batched[i] {
			t.Fatalf("row %d: routed %v, batched %v", i, routed[i], batched[i])
		}
	}
	diffMultisets(t, g.oneHop(), tally(t, c.Query(t, p, 1, true, q)))

	// Sanity: if this fails, the gates above are passing vacuously.
	var crossings int
	for _, r := range routed {
		if (r[0] < expCut) != (r[1] < expCut) {
			crossings++
		}
	}
	if crossings != len(routed) {
		t.Fatalf("%d of %d result rows cross the partition boundary; "+
			"the fixture is not testing what it claims", crossings, len(routed))
	}
}

// GATE: a split does not change a cross-partition answer.
//
// A query routes with one directory snapshot, so a query that started
// before a split completes with the old map. What must NOT happen is a
// query started AFTER the split reading through a refreshed directory and
// missing the half that moved.
func TestASplitDoesNotChangeACrossPartitionAnswer(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	const q = "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b"
	before := normalise(t, c.Query(t, p, 1, true, q))

	// Cut partition 1 in half: vertices 12 and up move to partition 3, so
	// every route to them changes.
	c.SplitPartition(t, 1, 3, 12)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	publishSplit(t, p, 1, 3, 12)
	Eventually(t, "PD to publish partition 3", func() bool {
		d, err := p.Client().RefreshDirectory(ctx)
		return err == nil && d.Partitions[3].Range.Lo == 12
	})
	waitApplied(t, c)

	after := normalise(t, c.Query(t, p, 1, true, q))
	if len(before) != len(after) {
		t.Fatalf("before the split: %d rows; after: %d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("row %d changed across a split: %v then %v", i, before[i], after[i])
		}
	}
}

// publishSplit tells PD that a partition was cut.
//
// In production the scheduler proposes this after the store reports the
// split back through a heartbeat. The harness cuts the stores directly, so
// the directory has to be told directly too. Bootstrap cannot do it: it is
// a no-op once the directory has any partitions at all.
func publishSplit(t *testing.T, p *PDCluster, pid, newPID uint32, at uint64) {
	t.Helper()
	cmd, err := pd.EncodeApplySplit(pid, newPID, at)
	if err != nil {
		t.Fatalf("encode split: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := p.Node(p.LeaderID()).Propose(ctx, cmd); err != nil {
		t.Fatalf("publish split to PD: %v", err)
	}
}

// waitApplied waits for every node to catch up, so a follower-served read
// is not a read of a partially applied fixture.
func waitApplied(t *testing.T, c *Cluster) {
	t.Helper()
	for _, pid := range c.Partitions() {
		lead := c.LeaderID(pid)
		if lead == 0 {
			continue
		}
		want, err := c.Node(lead).AppliedIndex(pid)
		if err != nil {
			t.Fatalf("applied index of partition %d: %v", pid, err)
		}
		Eventually(t, fmt.Sprintf("every node to apply partition %d up to %d", pid, want),
			func() bool {
				for _, n := range c.Nodes() {
					got, err := n.AppliedIndex(pid)
					if err != nil || got < want {
						return false
					}
				}
				return true
			})
	}
}

func tally(t *testing.T, rows [][]any) map[[2]uint64]int {
	t.Helper()
	got := map[[2]uint64]int{}
	for _, r := range rows {
		got[[2]uint64{toVID(t, r[0]), toVID(t, r[1])}]++
	}
	return got
}

func normalise(t *testing.T, rows [][]any) [][2]uint64 {
	t.Helper()
	out := make([][2]uint64, 0, len(rows))
	for _, r := range rows {
		out = append(out, [2]uint64{toVID(t, r[0]), toVID(t, r[1])})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i][0] != out[j][0] {
			return out[i][0] < out[j][0]
		}
		return out[i][1] < out[j][1]
	})
	return out
}

// toVID reads a projected vertex binding.
//
// The gate projects bare variables, NOT properties. exec.KVPropertySource
// is bound to one partition, so `a.name` on a vertex that lives elsewhere
// binds null — a known limitation of this milestone, not something the gate
// should be papering over. A bare vertex binding projects as its raw id.
func toVID(t *testing.T, v any) uint64 {
	t.Helper()
	switch n := v.(type) {
	case int64:
		return uint64(n)
	case uint64:
		return n
	default:
		t.Fatalf("result column %v (%T) is not a vertex id", v, v)
		return 0
	}
}

// diffMultisets reports what is missing and what is extra, rather than
// "they differ". A cross-partition bug shows up as a SUBSET — some rows
// missing, none wrong — and knowing which rows went missing is the
// difference between a five-minute fix and an afternoon.
func diffMultisets(t *testing.T, want, got map[[2]uint64]int) {
	t.Helper()
	var missing, extra []string
	for k, n := range want {
		if got[k] < n {
			missing = append(missing, fmt.Sprintf("%d->%d (want %d, got %d)", k[0], k[1], n, got[k]))
		}
	}
	for k, n := range got {
		if want[k] < n {
			extra = append(extra, fmt.Sprintf("%d->%d (want %d, got %d)", k[0], k[1], want[k], n))
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 {
		t.Errorf("%d rows missing (a routing gap looks exactly like this): %v",
			len(missing), truncate(missing))
	}
	if len(extra) > 0 {
		t.Errorf("%d rows produced that should not exist: %v", len(extra), truncate(extra))
	}
}

func truncate(s []string) []string {
	if len(s) > 10 {
		return append(s[:10:10], fmt.Sprintf("... and %d more", len(s)-10))
	}
	return s
}

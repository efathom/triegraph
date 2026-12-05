package server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// stubControlPlane answers the two questions a run asks of PD. Standing up a
// real quorum to answer them would test PD, not the run driver; the cluster
// gate in test/cluster runs against the real thing.
type stubControlPlane struct {
	ts  uint64
	dir *pd.Directory
}

func (s *stubControlPlane) Timestamp(context.Context) (uint64, error) { return s.ts, nil }
func (s *stubControlPlane) RefreshDirectory(context.Context) (*pd.Directory, error) {
	return s.dir, nil
}

// pieNode is one node of a two-node cluster with the PIE service registered.
type pieNode struct {
	node *cluster.Node
	svc  *PieService
	runs *Runs
}

// startPieCluster brings up n single-partition nodes that can see each other,
// each serving the PIE service. Node i hosts partition i.
func startPieCluster(t *testing.T, n int) []*pieNode {
	t.Helper()

	// Every node's Peers map must be complete before ANY node starts, so the
	// listeners are bound first and the addresses read back — the same
	// reservation problem cluster.Config.Listener exists for.
	lis := make([]net.Listener, n)
	peers := map[uint64]string{}
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[i] = l
		peers[uint64(i+1)] = l.Addr().String()
	}

	parts := map[uint32]cluster.Partition{}
	for i := 0; i < n; i++ {
		parts[uint32(i+1)] = cluster.Partition{Voters: []uint64{uint64(i + 1)}}
	}

	out := make([]*pieNode, n)
	for i := 0; i < n; i++ {
		pn := &pieNode{runs: NewRuns(RunsOptions{})}
		node, err := cluster.Open(cluster.Config{
			NodeID: uint64(i + 1), Addr: peers[uint64(i+1)], Listener: lis[i],
			Peers: peers, Partitions: parts,
			RaftDir: t.TempDir(), DataDir: t.TempDir(),
			// As written; a one-node run is one partition, managed by default.
			ManagedStore: cluster.StoreMode(false),
			RegisterServices: []func(*grpc.Server, *cluster.Node){
				func(gs *grpc.Server, n *cluster.Node) {
					// The hook is handed the node, so the service is built
					// here rather than after Open returns — which would be
					// too late, since Open starts serving before it returns.
					pn.svc = NewPieService(n, pn.runs)
					rpc.RegisterPieServer(gs, pn.svc)
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pn.runs.CloseAll(); _ = node.Close() })
		pn.node = node
		out[i] = pn
	}

	// Give each partition the slice of the keyspace it owns, matching the
	// directory below. A store whose range record still says "everything"
	// allocates every id from the low end, so every vertex would land in
	// partition 1's range and the fixture would not straddle the boundary at
	// all — it would pass while testing nothing.
	//
	// Wait for each single-voter group to elect itself first. A write before that
	// comes back "raft proposal dropped", which is a startup race rather than
	// anything about the run driver.
	for i, pn := range out {
		pid := uint32(i + 1)
		deadline := time.Now().Add(30 * time.Second)
		for pn.node.LeaderID(pid) == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("partition %d never elected a leader", pid)
			}
			time.Sleep(10 * time.Millisecond)
		}
		sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := pn.node.SetRange(sctx, pid, shardBounds(i, n))
		cancel()
		if err != nil {
			t.Fatalf("set range for partition %d: %v", pid, err)
		}
	}
	return out
}

// shardBounds splits the id space evenly, giving the last partition whatever
// rounding left over.
func shardBounds(i, parts int) kv.VIDRange {
	step := (^uint64(0)) / uint64(parts)
	lo := step * uint64(i)
	hi := lo + step
	if i == parts-1 {
		hi = ^uint64(0)
	}
	return kv.VIDRange{Lo: lo, Hi: hi}
}

// directoryFor builds a directory that splits the id space evenly across the
// nodes, one partition each.
func directoryFor(nodes []*pieNode) *pd.Directory {
	dir := pd.NewDirectory()
	for i := range nodes {
		id := uint32(i + 1)
		dir.Partitions[id] = pd.PartitionMeta{
			ID: id, Voters: []uint64{uint64(i + 1)}, Leader: uint64(i + 1),
			// The SAME split the stores were given: a directory that
			// disagreed with the range records would route a vertex to a
			// partition whose store refuses to own it.
			Range: shardBounds(i, len(nodes)),
		}
	}
	return dir
}

// The compute goes to the data: a run driven from node 1 executes partition
// 2's vertex work on node 2, and comes back with an answer covering both.
//
// MaxID over a cycle that straddles the boundary, so the answer cannot be
// reached without boundary messages crossing in both directions — a run where
// the partitions never talked would settle on each partition's own local
// maximum and, on a fixture chosen so those differ, produce visibly wrong
// values rather than a lucky right one.
func TestRunPIEAcrossTwoNodes(t *testing.T) {
	nodes := startPieCluster(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	dir := directoryFor(nodes)
	seedCycle(t, ctx, nodes, dir)

	res, err := RunPIE(ctx, nodes[0].node, &stubControlPlane{ts: 1, dir: dir}, nodes[0].svc,
		PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 50})
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("values=%d messages=%d supersteps=%d", len(res.Values), res.Messages, res.Supersteps)
	if res.Messages == 0 {
		t.Fatal("no boundary message crossed; the partitions never talked, so a correct " +
			"answer here would be luck rather than a distributed run")
	}
	if len(res.Values) != 3 {
		t.Fatalf("got %d values, want 3", len(res.Values))
	}

	// Every vertex in the cycle must reach the component maximum, which lives
	// on one partition only.
	var want uint64
	for v := range res.Values {
		if v > want {
			want = v
		}
	}
	codec := pie.Uint64Codec{}
	for v, raw := range res.Values {
		got, err := codec.Decode(raw)
		if err != nil {
			t.Fatalf("vertex %d: %v", v, err)
		}
		if got != want {
			t.Errorf("vertex %d = %d, want the component maximum %d", v, got, want)
		}
	}

	// Teardown must have run on every node it reached. A node left holding a
	// run holds its State, its arena pins and its fragment views until the
	// reaper gets to it, and the reaper's timeout is minutes.
	for i, n := range nodes {
		if got := n.runs.Len(); got != 0 {
			t.Errorf("node %d is still holding %d runs after RunPIE returned", i+1, got)
		}
	}
}

// A version this cluster does not have must be refused before a single
// fragment opens, not answered from whichever version a node happens to hold.
func TestRunPIERefusesAnUnknownVersion(t *testing.T) {
	nodes := startPieCluster(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := directoryFor(nodes)
	_, err := RunPIE(ctx, nodes[0].node, &stubControlPlane{ts: 1, dir: dir}, nodes[0].svc,
		PIERequest{Algorithm: "triegraph.maxid", Version: 7, MaxSupersteps: 50})
	if err == nil {
		t.Fatal("a run asked for an unregistered version and succeeded")
	}
	for i, n := range nodes {
		if got := n.runs.Len(); got != 0 {
			t.Errorf("node %d is holding %d runs after a refused start", i+1, got)
		}
	}
}

// seedCycle writes A(p1) -> B(p2) -> C(p2) -> A, so the cycle straddles the
// boundary in both directions.
func seedCycle(t *testing.T, ctx context.Context, nodes []*pieNode, dir *pd.Directory) {
	t.Helper()
	const etype = uint16(9)

	a, err := nodes[0].node.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := nodes[1].node.NextVertexID(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	c, err := nodes[1].node.NextVertexID(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Assert the placement really straddles the boundary rather than hoping
	// the id allocator and the directory agree by construction.
	for _, x := range []struct {
		vid  uint64
		want uint32
	}{{a, 1}, {b, 2}, {c, 2}} {
		p, err := dir.Route(x.vid)
		if err != nil {
			t.Fatal(err)
		}
		if p.ID != x.want {
			t.Fatalf("vertex %d routes to partition %d, want %d; the fixture does not straddle the boundary",
				x.vid, p.ID, x.want)
		}
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(nodes[0].node.Write(ctx, 1, func(x *kv.Txn) error { return x.CreateVertex(1, a, []uint16{7}) }))
	must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error {
		if err := x.CreateVertex(2, b, []uint16{7}); err != nil {
			return err
		}
		return x.CreateVertex(2, c, []uint16{7})
	}))
	// A cross-partition edge's two halves live on different partitions.
	must(nodes[0].node.Write(ctx, 1, func(x *kv.Txn) error { return x.SetEdgeOut(1, a, etype, b, 0, nil) }))
	must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeIn(2, b, etype, a, 0) }))
	must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeLocal(2, b, etype, c, 0, nil) }))
	must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error { return x.SetEdgeOut(2, c, etype, a, 0, nil) }))
	must(nodes[0].node.Write(ctx, 1, func(x *kv.Txn) error { return x.SetEdgeIn(1, a, etype, c, 0) }))
}

var _ = fmt.Sprintf

// THE top-k gate: each fragment must return k, never k divided among them.
//
// The fixture puts every winner on ONE partition. That is what distinguishes
// the two rules: with the winners spread evenly, a split budget still happens
// to collect them and the bug hides. Four hub vertices live in partition 1
// and every leaf in partition 2 points at them, so PageRank's four highest
// scores are all on one side of the cut.
func TestRunPIETopKAsksEachFragmentForK(t *testing.T) {
	nodes := startPieCluster(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	dir := directoryFor(nodes)
	hubs := seedHubsAndLeaves(t, ctx, nodes, dir)

	const k = 4
	res, err := RunPIE(ctx, nodes[0].node, &stubControlPlane{ts: 1, dir: dir}, nodes[0].svc,
		PIERequest{
			Algorithm: "triegraph.pagerank", Version: 1, MaxSupersteps: 200,
			TopK: &CollectTopK{K: k, Desc: true},
		})
	if err != nil {
		t.Fatal(err)
	}

	// Two fragments each returning k gives at most 2k rows before the merge;
	// the coordinator keeps them all and the caller's own LIMIT trims. What
	// matters is which vertices survived.
	got := map[uint64]bool{}
	for v := range res.Values {
		got[v] = true
	}
	t.Logf("collected %d vertices for k=%d across 2 fragments", len(got), k)

	for _, h := range hubs {
		if !got[h] {
			t.Errorf("hub %d is one of the top %d scores and was dropped; each fragment "+
				"must return k, not a share of it", h, k)
		}
	}
}

// seedHubsAndLeaves builds a star field: four hubs in partition 1, every leaf
// in partition 2 pointing at all of them.
func seedHubsAndLeaves(t *testing.T, ctx context.Context, nodes []*pieNode, dir *pd.Directory) []uint64 {
	t.Helper()
	const etype = uint16(9)

	var hubs, leaves []uint64
	for i := 0; i < 4; i++ {
		v, err := nodes[0].node.NextVertexID(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		hubs = append(hubs, v)
	}
	for i := 0; i < 8; i++ {
		v, err := nodes[1].node.NextVertexID(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		leaves = append(leaves, v)
	}
	// Assert the split really is what the test claims.
	for _, h := range hubs {
		if p, err := dir.Route(h); err != nil || p.ID != 1 {
			t.Fatalf("hub %d routes to partition %v, want 1", h, p.ID)
		}
	}
	for _, l := range leaves {
		if p, err := dir.Route(l); err != nil || p.ID != 2 {
			t.Fatalf("leaf %d routes to partition %v, want 2", l, p.ID)
		}
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(nodes[0].node.Write(ctx, 1, func(x *kv.Txn) error {
		for _, h := range hubs {
			if err := x.CreateVertex(1, h, []uint16{7}); err != nil {
				return err
			}
		}
		return nil
	}))
	must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error {
		for _, l := range leaves {
			if err := x.CreateVertex(2, l, []uint16{7}); err != nil {
				return err
			}
		}
		return nil
	}))
	// Every leaf points at every hub: the halves of a cross-partition edge
	// live on different partitions.
	for _, l := range leaves {
		for _, h := range hubs {
			must(nodes[1].node.Write(ctx, 2, func(x *kv.Txn) error {
				return x.SetEdgeOut(2, l, etype, h, 0, nil)
			}))
			must(nodes[0].node.Write(ctx, 1, func(x *kv.Txn) error {
				return x.SetEdgeIn(1, h, etype, l, 0)
			}))
		}
	}
	return hubs
}

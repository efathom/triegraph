package clustertest

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
)

// cut is the first vid of partition 2 in the sampling tests' two-partition
// cluster: everything at or above it lives there. Below 2^47 because that
// is the Ring's vid width; ShardBounds' even tiling would put it at 2^63.
const cut = 1 << 40

// twoPartitionRanges tiles the keyspace at cut.
var twoPartitionRanges = []kv.VIDRange{{Lo: 0, Hi: cut}, {Lo: cut, Hi: ^uint64(0)}}

// twoPartitionGraph writes seeds 1..4 into partition 1, each with 3
// out-edges into partition 2, whose vertices each have 2 out-edges back
// into partition 1. Returns the adjacency as the oracle.
func twoPartitionGraph(t *testing.T, c *SamplingCluster) map[uint64][]uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	adj := map[uint64][]uint64{}
	for s := uint64(1); s <= 4; s++ {
		for j := uint64(0); j < 3; j++ {
			adj[s] = append(adj[s], cut+s*10+j)
		}
	}
	for s := uint64(1); s <= 4; s++ {
		for _, d := range adj[s] {
			adj[d] = []uint64{d%7 + 1, d%7 + 2}
		}
	}
	for src, dsts := range adj {
		pid := uint32(1)
		if src >= cut {
			pid = 2
		}
		for _, dst := range dsts {
			if err := c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
				if err := x.CreateVertex(pid, src, []uint16{7}); err != nil {
					return err
				}
				return x.SetEdgeOut(pid, src, 3, dst, 0, nil)
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	c.RefreshAllSnapshots(t)
	return adj
}

func sampleFrom(t *testing.T, addr string, req *rpc.SampleRequest) ([][]sampling.Edge, []*rpc.SampleBlock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(addr, append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	stream, err := rpc.NewSamplingClient(conn).SampleNeighbors(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	var hops [][]sampling.Edge
	var blocks []*rpc.SampleBlock
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return hops, blocks
		}
		if err != nil {
			t.Fatalf("sampling from %s: %v", addr, err)
		}
		es, err := sampling.DecodeEdges(b.GetEdges())
		if err != nil {
			t.Fatal(err)
		}
		hops = append(hops, es)
		blocks = append(blocks, b)
	}
}

// GATE: a two-hop sample whose seeds live in one partition and whose
// neighbours live in another comes back complete, with every edge traceable
// to its seed, from whichever node coordinates it -- including a node that
// hosts neither partition and must fan every hop out.
func TestSampleAcrossTwoPartitionsMatchesTheOracle(t *testing.T) {
	c := StartWithSampling(t, 3, 2, WithNonHostingNode(), WithRanges(twoPartitionRanges))
	adj := twoPartitionGraph(t, c)

	var firstBytes []byte
	for _, coordinator := range c.Nodes() {
		hops, blocks := sampleFrom(t, c.Addr(coordinator.ID()), &rpc.SampleRequest{
			Seeds: []uint64{1, 2, 3, 4}, Fanout: []uint32{2, 2}, Seed: 11, Etypes: []uint32{3},
		})
		if len(hops) != 2 {
			t.Fatalf("coordinator %d: %d hops, want 2", coordinator.ID(), len(hops))
		}
		// Oracle: every sampled edge exists; every seed got exactly 2 hop-0
		// edges; hop-1 edges descend from hop-0 dsts.
		per := map[uint64]int{}
		for _, e := range hops[0] {
			per[e.Seed]++
			if !slices.Contains(adj[e.Src], e.Dst) || e.Src != e.Seed || e.EType != 3 {
				t.Errorf("hop 0 edge %+v is not in the graph", e)
			}
		}
		for s := uint64(1); s <= 4; s++ {
			if per[s] != 2 {
				t.Errorf("seed %d got %d hop-0 edges, want 2", s, per[s])
			}
		}
		reached := map[uint64]bool{}
		for _, e := range hops[0] {
			reached[e.Dst] = true
		}
		if len(hops[1]) != 2*len(reached) {
			t.Errorf("hop 1 has %d edges for %d frontier vertices, want 2 each", len(hops[1]), len(reached))
		}
		for _, e := range hops[1] {
			if !slices.Contains(adj[e.Src], e.Dst) || e.Src < cut || !reached[e.Src] || e.Hop != 1 {
				t.Errorf("hop 1 edge %+v: src should be a partition-2 vertex reached at hop 0", e)
			}
		}
		// The same seed replays to the same draws whichever node coordinates.
		if firstBytes == nil {
			firstBytes = blocks[0].GetEdges()
		} else if string(blocks[0].GetEdges()) != string(firstBytes) {
			t.Errorf("coordinator %d drew different hop-0 edges from the same seed", coordinator.ID())
		}
		if len(blocks[0].GetSnapshots()) != 1 || blocks[0].GetSnapshots()[0].GetPartitionId() != 1 {
			t.Errorf("hop 0 snapshots = %v, want partition 1 only", blocks[0].GetSnapshots())
		}
	}
}

// Feature refs ride in the blocks: a hosting coordinator gets a ref into
// its own arena for the partition it holds, a non-hosting one gets none
// and pulls rows through GetFeatures instead, which relays them.
func TestSampleBlocksCarryFeatureRefsForLocalPartitions(t *testing.T) {
	c := StartWithSampling(t, 3, 2, WithNonHostingNode(), WithRanges(twoPartitionRanges))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var emb uint16
	for _, n := range c.Nodes() {
		cat, err := catalog.Open(n.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if emb, err = cat.EnsureProp("emb"); err != nil {
			t.Fatal(err)
		}
	}
	for s := uint64(1); s <= 4; s++ {
		vid := s
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
				return err
			}
			if err := x.Set(kv.VertexPropKey(1, vid, emb), exec.EncodeValue(exec.Vector32([]float32{float32(vid), 1}))); err != nil {
				return err
			}
			return x.SetEdgeOut(1, vid, 3, cut+vid, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	c.RefreshAllSnapshots(t)

	req := &rpc.SampleRequest{Seeds: []uint64{1, 2, 3, 4}, Fanout: []uint32{1}, Seed: 1, FeatureGroups: []string{"emb"}}
	_, blocks := sampleFrom(t, c.Addr(1), req)
	// One hop, so the block covers seeds and leaves: partition 1's four
	// seeds have rows, partition 2's leaves have none and say so.
	refs := blocks[0].GetFeatures()
	if len(refs) != 2 || refs[0].GetPartitionId() != 1 || refs[0].GetRows() != 4 || refs[0].GetDims() != 2 ||
		refs[1].GetPartitionId() != 2 || refs[1].GetRows() != 0 {
		t.Fatalf("hosting coordinator's refs = %v, want four rows in partition 1 and none in 2", refs)
	}
	g, err := features.Open(features.GroupPath(filepath.Join(c.Node(1).DataDir(), "features"), 1, "emb", refs[0].GetGeneration()))
	if err != nil {
		t.Fatalf("the ref names a generation with no file: %v", err)
	}
	defer func() { _ = g.Close() }()
	span := g.Bytes(refs[0].GetOffset(), refs[0].GetLength())
	if got := math.Float32frombits(binary.LittleEndian.Uint32(span[8:12])); got != 2 {
		t.Errorf("second gathered row starts with %v, want 2 (vid 2)", got)
	}

	_, blocks = sampleFrom(t, c.Addr(4), req)
	if n := len(blocks[0].GetFeatures()); n != 0 {
		t.Errorf("the non-hosting coordinator produced %d refs; it holds no arena to point into", n)
	}
	conn, err := grpc.NewClient(c.Addr(4), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	// The non-hosting node relays the row from a holder rather than
	// refusing: Task 6 retired UNIMPLEMENTED for a remote vid.
	stream, err := rpc.NewSamplingClient(conn).GetFeatures(ctx, &rpc.FeatureRequest{Group: "emb", Vids: sampling.EncodeVIDs([]uint64{1})})
	if err != nil {
		t.Fatal(err)
	}
	if relayed, err := stream.Recv(); err != nil || relayed.GetRows() != 1 || relayed.GetPartitionId() != 1 {
		t.Errorf("GetFeatures on a node without the partition: %v, %v, want the relayed row", relayed, err)
	}
	conn2, _ := grpc.NewClient(c.Addr(2), append(rpc.DialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	defer func() { _ = conn2.Close() }()
	stream, err = rpc.NewSamplingClient(conn2).GetFeatures(ctx, &rpc.FeatureRequest{Group: "emb", Vids: sampling.EncodeVIDs([]uint64{4, 1})})
	if err != nil {
		t.Fatal(err)
	}
	blk, err := stream.Recv()
	if err != nil || blk.GetRows() != 2 || len(blk.GetTensor()) != 16 {
		t.Fatalf("GetFeatures on a holder: %v, %v", blk, err)
	}
	if got := math.Float32frombits(binary.LittleEndian.Uint32(blk.GetTensor()[0:4])); got != 4 {
		t.Errorf("first streamed row starts with %v, want 4", got)
	}
}

// GATE: a subscriber sees edges as they land, and a split reports no
// moved edges (it is topology; Task 7 rewrites this test around that).
func TestSubscribeDeltasFollowsWritesAndASplit(t *testing.T) {
	// Managed: deltas carry PD's commit timestamps, which is what keeps a
	// cursor meaningful across the split below.
	c := StartWithSampling(t, 3, 1, WithManagedStore())
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(c.Addr(2), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cl := rpc.NewSamplingClient(conn)
	// The ring was born after the harness's own writes (the range records),
	// so a subscriber from 0 is behind it and must be told so; one from a
	// timestamp taken after the birth is not.
	early, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 0, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	if d, err := early.Recv(); err != nil || !d.GetResync() {
		t.Fatalf("a subscriber from before the ring's birth got %v, %v; want resync", d, err)
	}
	since, err := c.PD.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: since, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	// Three edges, two below the coming split point and one above it.
	for _, e := range [][2]uint64{{1, 2}, {2, 3}, {5000, 1}} {
		src, dst := e[0], e[1]
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, src, []uint16{7}); err != nil {
				return err
			}
			return x.SetEdgeOut(1, src, 3, dst, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	got := map[[2]uint64]bool{}
	var lastTS uint64
	for len(got) < 3 {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if d.GetResync() {
			t.Fatal("a subscriber from after the ring's birth was told to resync")
		}
		ins, _ := sampling.DecodeEdges(d.GetInserted())
		for _, e := range ins {
			if e.EType != 3 {
				t.Errorf("inserted edge %+v has the wrong type", e)
			}
			got[[2]uint64{e.Src, e.Dst}] = true
		}
		if d.GetTs() < lastTS {
			t.Errorf("deltas out of order: %d after %d", d.GetTs(), lastTS)
		}
		lastTS = d.GetTs()
	}
	if !got[[2]uint64{1, 2}] || !got[[2]uint64{2, 3}] || !got[[2]uint64{5000, 1}] {
		t.Fatalf("inserted edges = %v", got)
	}

	// Split at 1000: the edge from 5000 moves to partition 2. A split is
	// topology, not edges: partition 1 reports it as an event, and neither
	// partition reports the moved edge.
	c.SplitPartition(t, 1, 2, 1000)
	// A marker write on partition 1, after the event.
	if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, 7, []uint16{7}); err != nil {
			return err
		}
		return x.SetEdgeOut(1, 7, 3, 8, 0, nil)
	}); err != nil {
		t.Fatal(err)
	}
	// Closes may interleave as bare closed_ts deltas; everything else on
	// the stream, in order, is the split and then the marker.
	var splitAt uint64
	for sawMarker := false; !sawMarker; {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		ins, _ := sampling.DecodeEdges(d.GetInserted())
		del, _ := sampling.DecodeEdges(d.GetDeleted())
		switch tp := d.GetTopology(); {
		case tp != nil:
			if splitAt != 0 || tp.GetKind() != rpc.TopologyEvent_SPLIT || tp.GetOther() != 2 || tp.GetAt() != 1000 ||
				d.GetPartitionId() != 1 || len(ins)+len(del) != 0 {
				t.Fatalf("topology delta = %v", d)
			}
			splitAt = d.GetTs()
		case len(ins)+len(del) > 0:
			if splitAt == 0 || len(del) != 0 || len(ins) != 1 || ins[0].Src != 7 || d.GetPartitionId() != 1 {
				t.Fatalf("after the split partition 1 reported %v (inserted %v, deleted %v), want the event then only the marker edge", d, ins, del)
			}
			sawMarker = true
		}
	}
	// Partition 2's ring is born at the split: a cursor from the split's
	// timestamp is not behind it, so no resync, and the edge that moved
	// is not reported as an insert -- the first insert is a new write.
	moved, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: splitAt, PartitionIds: []uint32{2}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	Eventually(t, "partition 2 to elect a leader", func() bool { return c.Leader(2) != nil })
	if err := c.Leader(2).Write(ctx, 2, func(x *kv.Txn) error {
		if err := x.CreateVertex(2, 5001, []uint16{7}); err != nil {
			return err
		}
		return x.SetEdgeOut(2, 5001, 3, 9, 0, nil)
	}); err != nil {
		t.Fatal(err)
	}
	for {
		d, err := moved.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if d.GetResync() || d.GetPartitionId() != 2 {
			t.Fatalf("partition 2 subscribed from the split sent %v", d)
		}
		if ins, _ := sampling.DecodeEdges(d.GetInserted()); len(ins) > 0 {
			if len(ins) != 1 || ins[0].Src != 5001 {
				t.Fatalf("partition 2 inserted %v, want only the new edge, not the one that moved", ins)
			}
			return
		}
	}
}

// An idle partition still moves its subscribers' clocks: with no writes the
// leader's closes arrive as bare deltas whose closed_ts only rises.
func TestAnIdlePartitionStreamsAdvancingClosedTs(t *testing.T) {
	c := StartWithSampling(t, 3, 1, WithManagedStore(), WithCloseInterval(100*time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(c.Addr(2), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	since, err := c.PD.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := rpc.NewSamplingClient(conn).SubscribeDeltas(ctx,
		&rpc.DeltaSubscription{SinceTs: since, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	var firstAt time.Time
	for seen := 0; seen < 3; {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if d.GetResync() {
			continue // the ring's own birth, if it postdates since
		}
		if len(d.GetInserted())+len(d.GetDeleted())+len(d.GetFeatures()) != 0 || d.GetTopology() != nil {
			t.Fatalf("an idle partition sent %v", d)
		}
		if d.GetClosedTs() <= last {
			t.Fatalf("closed_ts %d after %d", d.GetClosedTs(), last)
		}
		last = d.GetClosedTs()
		if seen == 0 {
			firstAt = time.Now()
		}
		seen++
	}
	// Three closes at 100 ms take 200 ms after the first; at the 1 s
	// default they would take 2 s. 1 s is generous for CI and fails the
	// default.
	if took := time.Since(firstAt); took > time.Second {
		t.Fatalf("two more closes took %s with a 100 ms close interval", took)
	}
}

// GATE: a partition that splits between a coordinator reading the
// directory and asking for a hop refuses the vertices it no longer holds;
// the coordinator re-routes them through a fresh directory, so the block
// still tiles the frontier. Until PD has heard of the split the request
// fails outright -- never a block short of some seeds with OK on it.
func TestASplitMidRequestStillTilesTheFrontier(t *testing.T) {
	c := StartWithSampling(t, 3, 1, WithManagedStore(), WithNonHostingNode())
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	for s := uint64(1); s <= 4; s++ {
		vid := s
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
				return err
			}
			return x.SetEdgeOut(1, vid, 3, 100+vid, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	c.RefreshAllSnapshots(t)
	req := &rpc.SampleRequest{Seeds: []uint64{1, 2, 3, 4}, Fanout: []uint32{1}, Seed: 1}
	// The coordinator (a node hosting nothing) reads and caches the
	// directory: one partition holds everything.
	hops, _ := sampleFrom(t, c.Addr(4), req)
	if len(hops[0]) != 4 {
		t.Fatalf("before the split: %d edges, want 4", len(hops[0]))
	}

	// Vertices 3 and 4 move to partition 2. The holders' Rings for
	// partition 1 still contain them until a refresh; ownership is what
	// keeps them from being served from there.
	c.SplitPartition(t, 1, 2, 3)

	conn, err := grpc.NewClient(c.Addr(4), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cl := rpc.NewSamplingClient(conn)
	// Before PD has heard of the split: the coordinator's directory still
	// says partition 1 holds everything, partition 1 refuses 3 and 4, the
	// fresh directory says the same, and the request fails -- rather
	// than a block short of two seeds.
	stream, err := cl.SampleNeighbors(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("with PD behind the split: %v, want UNAVAILABLE", err)
	}
	Eventually(t, "the coordinator to sample across the split", func() bool {
		// Tell PD; its directory adopts the split from the reported ranges.
		for _, n := range c.Nodes() {
			if err := n.ReportToPD(ctx, c.PD.Client()); err != nil {
				t.Fatal(err)
			}
		}
		stream, err := cl.SampleNeighbors(ctx, req)
		if err != nil {
			return false
		}
		b, err := stream.Recv()
		if err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("mid-split sample failed with %v, want UNAVAILABLE or a complete block", err)
			}
			return false
		}
		edges, _ := sampling.DecodeEdges(b.GetEdges())
		per := map[uint64]bool{}
		for _, e := range edges {
			per[e.Seed] = true
		}
		if len(per) != 4 {
			t.Fatalf("a block short of seeds was answered OK: seeds %v (unrouted %d, snapshots %v)",
				per, b.GetUnrouted(), b.GetSnapshots())
		}
		snaps := b.GetSnapshots()
		if len(snaps) != 2 || snaps[0].GetPartitionId() != 1 || snaps[1].GetPartitionId() != 2 {
			t.Fatalf("snapshots = %v, want partitions 1 and 2", snaps)
		}
		return true
	})
}

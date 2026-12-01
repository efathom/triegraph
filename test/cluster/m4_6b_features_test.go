package clustertest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
)

// embVIDs are the vertices with an "emb" row: two in partition 1, two in
// partition 2 (at or above cut).
var embVIDs = []uint64{1, 2, cut + 10, cut + 30}

// featureCluster is a three-voter, two-partition cluster plus a node that
// hosts nothing (node 4), with an "emb" vector (dims 4) on every embVID.
// Every partition lives on every voter, so the non-hosting node is how a
// test makes every row remote.
func featureCluster(t *testing.T) *SamplingCluster {
	t.Helper()
	return featureClusterWith(t, WithNonHostingNode())
}

// featureClusterWith is featureCluster over the given topology options.
func featureClusterWith(t *testing.T, opts ...Option) *SamplingCluster {
	t.Helper()
	nodes := 3
	for _, o := range opts {
		var so startOptions
		o(&so)
		if so.placement != nil {
			nodes = 2
		}
	}
	c := StartWithSampling(t, nodes, 2, append([]Option{WithManagedStore(), WithRanges(twoPartitionRanges)}, opts...)...)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// The catalog is per partition: each names "emb" for itself.
	emb := map[uint32]uint16{}
	for _, pid := range []uint32{1, 2} {
		for _, n := range c.Nodes() {
			cat, err := catalog.Open(n.Store(), pid)
			if err != nil {
				t.Fatal(err)
			}
			if emb[pid], err = cat.EnsureProp("emb"); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, vid := range embVIDs {
		pid := uint32(1)
		if vid >= cut {
			pid = 2
		}
		if err := c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
			if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
				return err
			}
			return x.Set(kv.VertexPropKey(pid, vid, emb[pid]),
				exec.EncodeValue(exec.Vector32([]float32{float32(vid % 1000), 1, 2, 3})))
		}); err != nil {
			t.Fatal(err)
		}
	}
	c.RefreshAllSnapshots(t)
	return c
}

// pullFeatures asks addr for vids of "emb" and returns every block.
func pullFeatures(ctx context.Context, addr string, vids []uint64) ([]*rpc.FeatureBlock, error) {
	conn, err := grpc.NewClient(addr, append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	stream, err := rpc.NewSamplingClient(conn).GetFeatures(ctx, &rpc.FeatureRequest{
		Group: "emb", Vids: sampling.EncodeVIDs(vids)})
	if err != nil {
		return nil, err
	}
	var out []*rpc.FeatureBlock
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, b)
	}
}

// rowsOf returns the vids a stream of blocks delivered, checking each
// block's tensor is the size its rows and dims say.
func rowsOf(t *testing.T, blocks []*rpc.FeatureBlock) map[uint64]uint32 {
	t.Helper()
	got := map[uint64]uint32{}
	for _, b := range blocks {
		vids, err := sampling.DecodeVIDs(b.GetVids())
		if err != nil {
			t.Fatal(err)
		}
		if len(vids) != int(b.GetRows()) || len(b.GetTensor()) != int(b.GetRows()*b.GetDims()*4) {
			t.Fatalf("block of %d vids has rows=%d dims=%d and %d tensor bytes",
				len(vids), b.GetRows(), b.GetDims(), len(b.GetTensor()))
		}
		for _, v := range vids {
			got[v] = b.GetPartitionId()
		}
	}
	return got
}

// servedBy is the node whose replica produced a block for pid when `asked`
// was asked: itself if it hosts pid, else whichever node its router sends
// a peer read to. Replicas build their snapshots independently, so a
// block's timestamp is only comparable to that replica's.
func servedBy(t *testing.T, c *SamplingCluster, asked uint64, pid uint32) uint64 {
	t.Helper()
	if c.Serving(asked).Hosts(pid) {
		return asked
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node, err := sampling.NewPDRouter(c.PD.Client(), asked).Serve(ctx, pid)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// GATE: a node asked for rows in partitions it does not hold pulls them
// from the owners and returns every row, each block naming the partition
// it came from and the snapshot it was read at.
func TestGetFeaturesReachesAPartitionOnAnotherNode(t *testing.T) {
	c := featureCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for _, asked := range []uint64{1, 4} { // a holder, and a node holding nothing
		blocks, err := pullFeatures(ctx, c.Addr(asked), embVIDs)
		if err != nil {
			t.Fatalf("node %d: %v", asked, err)
		}
		got := rowsOf(t, blocks)
		if len(got) != len(embVIDs) {
			t.Fatalf("node %d returned rows for %v, want %v", asked, got, embVIDs)
		}
		for v, pid := range got {
			want := uint32(1)
			if v >= cut {
				want = 2
			}
			if pid != want {
				t.Errorf("node %d: vid %d came in a block for partition %d, want %d", asked, v, pid, want)
			}
		}
		var last uint32
		for _, b := range blocks {
			if b.GetPartitionId() < last {
				t.Errorf("node %d: blocks not in ascending partition order", asked)
			}
			last = b.GetPartitionId()
			if want := c.Serving(servedBy(t, c, asked, b.GetPartitionId())).SnapshotTS(b.GetPartitionId()); b.GetSnapshotTs() != want || want == 0 {
				t.Errorf("node %d: partition %d block at ts %d, want the partition's snapshot %d",
					asked, b.GetPartitionId(), b.GetSnapshotTs(), want)
			}
		}
	}
}

// GATE: a partition that splits after the asking node cached the
// directory still yields every row. The owner refuses the vids it no
// longer holds with OUT_OF_RANGE; the asker re-reads the directory and
// asks again.
func TestARemotePullFollowsASplit(t *testing.T) {
	c := featureCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	// Caches the directory on node 4's router.
	if blocks, err := pullFeatures(ctx, c.Addr(4), embVIDs); err != nil || len(rowsOf(t, blocks)) != len(embVIDs) {
		t.Fatalf("before the split: %v", err)
	}
	c.SplitPartition(t, 2, 3, cut+20) // cut+30 moves to partition 3
	// The split carried the catalog to the child, so its rows have names;
	// rebuild so its feature groups come from a snapshot that has them.
	c.RefreshAllSnapshots(t)
	Eventually(t, "the pull to complete across the split", func() bool {
		// Tell PD; its directory adopts the split from the reported ranges.
		for _, n := range c.Nodes() {
			if err := n.ReportToPD(ctx, c.PD.Client()); err != nil {
				t.Fatal(err)
			}
		}
		blocks, err := pullFeatures(ctx, c.Addr(4), embVIDs)
		if err != nil {
			if code := status.Code(err); code != codes.Unavailable && code != codes.OutOfRange {
				t.Fatalf("mid-split pull failed with %v, want UNAVAILABLE or complete rows", err)
			}
			return false
		}
		got := rowsOf(t, blocks)
		return len(got) == len(embVIDs) && got[cut+30] == 3
	})
}

// A node whose owners are all down says UNAVAILABLE: not NOT_FOUND, not an
// empty stream with OK on it.
func TestARemotePullWithThePeerDownIsUnavailable(t *testing.T) {
	c := featureCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, id := range []uint64{1, 2, 3} {
		c.Kill(id)
	}
	blocks, err := pullFeatures(ctx, c.Addr(4), embVIDs)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("with every owner down: %d blocks, %v, want UNAVAILABLE", len(blocks), err)
	}
}

// One call mixing a partition this node holds with one it does not: the
// local rows come from its own Serving, the rest from the owner, in
// ascending partition order, each block naming where it came from.
func TestGetFeaturesMixesLocalAndRemotePartitions(t *testing.T) {
	c := featureClusterWith(t, WithPlacement(map[uint32][]uint64{1: {1}, 2: {2}}))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if !c.Serving(1).Hosts(1) || c.Serving(1).Hosts(2) {
		t.Fatalf("placement: node 1 hosts 1=%v 2=%v, want only partition 1", c.Serving(1).Hosts(1), c.Serving(1).Hosts(2))
	}
	blocks, err := pullFeatures(ctx, c.Addr(1), embVIDs)
	if err != nil {
		t.Fatal(err)
	}
	got := rowsOf(t, blocks)
	if len(got) != len(embVIDs) {
		t.Fatalf("returned rows for %v, want %v", got, embVIDs)
	}
	var pids []uint32
	for _, b := range blocks {
		pids = append(pids, b.GetPartitionId())
		owner := b.GetPartitionId() // partition p lives on node p
		if want := c.Serving(uint64(owner)).SnapshotTS(b.GetPartitionId()); b.GetSnapshotTs() != want || want == 0 {
			t.Errorf("partition %d block at ts %d, want its owner's snapshot %d", b.GetPartitionId(), b.GetSnapshotTs(), want)
		}
	}
	if len(pids) != 2 || pids[0] != 1 || pids[1] != 2 {
		t.Errorf("blocks for partitions %v, want [1 2]", pids)
	}
}

// A resync can name a partition the trainer's node does not hold, and the
// re-read must be at a snapshot newer than the loss: the node it is attached
// to relays RefreshSnapshot to the partition's owner, as it relays feature
// pulls, instead of answering NOT_FOUND to a consumer that has no other node
// to ask. A peer call for a partition the peer does not hold is still
// NOT_FOUND, so a stale directory cannot bounce a refresh between nodes.
func TestRefreshSnapshotReachesAPartitionOnAnotherNode(t *testing.T) {
	c := featureClusterWith(t, WithPlacement(map[uint32][]uint64{1: {1}, 2: {2}}))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(c.Addr(1), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := rpc.NewSamplingClient(conn)
	before := c.Serving(2).SnapshotTS(2)
	resp, err := client.RefreshSnapshot(ctx, &rpc.RefreshRequest{PartitionId: 2})
	if err != nil {
		t.Fatalf("refresh partition 2 through node 1: %v", err)
	}
	if after := c.Serving(2).SnapshotTS(2); !resp.GetRebuilt() || resp.GetSnapshotTs() != after || after <= before {
		t.Errorf("refresh through node 1: rebuilt=%v at %d; the owner's snapshot went %d -> %d",
			resp.GetRebuilt(), resp.GetSnapshotTs(), before, after)
	}
	_, err = client.RefreshSnapshot(ctx, &rpc.RefreshRequest{PartitionId: 2, Peer: true})
	if status.Code(err) != codes.NotFound {
		t.Errorf("a peer refresh of a partition node 1 does not hold: %v, want NOT_FOUND", err)
	}
}

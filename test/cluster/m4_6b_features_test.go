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
	c := StartWithSampling(t, 3, 2, WithManagedStore(), WithNonHostingNode(), WithRanges(twoPartitionRanges))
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
			if want := c.Serving(1).SnapshotTS(b.GetPartitionId()); b.GetSnapshotTs() != want || want == 0 {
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
	// The catalog is per partition and a split does not copy it, so the
	// child names no property until told; the vertex rows moved with their
	// property ids (a fresh catalog hands out the same ones). Then rebuild:
	// the child's feature groups come from its snapshot.
	for _, n := range c.Nodes() {
		cat, err := catalog.Open(n.Store(), 3)
		if err != nil {
			t.Fatal(err)
		}
		if id, err := cat.EnsureProp("emb"); err != nil || id != 1 {
			t.Fatalf("partition 3's emb property = %d, %v, want the id the rows carry", id, err)
		}
	}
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

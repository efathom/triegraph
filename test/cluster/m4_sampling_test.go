package clustertest

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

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

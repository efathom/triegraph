package server

import (
	"context"
	"net"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/sampling"
)

// singleClusterNode is one voter hosting partition 1 in temp dirs, with a
// leader elected.
func singleClusterNode(t *testing.T) *cluster.Node {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	cn, err := cluster.Open(cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		RaftDir: t.TempDir(), DataDir: t.TempDir(),
		Partitions: map[uint32]cluster.Partition{1: {Voters: []uint64{1}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cn.Close() })
	if err := cn.Campaign(1); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for cn.LeaderID(1) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cn.LeaderID(1) == 0 {
		t.Fatal("no leader")
	}
	return cn
}

// One cluster node hosting one partition: Serving attaches it on first
// use, builds a snapshot, and refreshes no faster than the interval.
func TestServingBuildsASnapshotOnFirstUseAndRateLimitsRefresh(t *testing.T) {
	cn := singleClusterNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for v := uint64(1); v <= 5; v++ {
		vid := v
		if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
				return err
			}
			return x.SetEdgeLocal(1, vid, 3, vid+1, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Hour})
	defer s.Close()
	if !s.Hosts(1) || s.Hosts(2) {
		t.Fatal("Hosts is wrong")
	}
	smp, ts, err := s.Open(ctx, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer smp.Close()
	if ts != 0 {
		t.Errorf("snapshot ts on an unmanaged store = %d, want 0", ts)
	}
	if d := smp.OutDegree(1); d != 1 {
		t.Errorf("vertex 1 has out-degree %d in the snapshot, want 1", d)
	}
	// A refresh inside the interval is refused with the current ts.
	if _, err := s.Refresh(ctx, 1); err == nil {
		t.Error("a refresh inside MinRebuildInterval was allowed")
	}
	if _, _, err := s.Open(ctx, 2, nil); err == nil {
		t.Error("opened a partition this node does not host")
	}
}

// A refresh outside the interval sees writes the first snapshot missed.
func TestServingRefreshSeesNewEdges(t *testing.T) {
	cn := singleClusterNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	write := func(src, dst uint64) {
		t.Helper()
		if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
			return x.SetEdgeLocal(1, src, 3, dst, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 2)
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond})
	defer s.Close()
	smp, _, err := s.Open(ctx, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	smp.Close()
	write(1, 3)
	if _, err := s.Refresh(ctx, 1); err != nil {
		t.Fatal(err)
	}
	smp, _, err = s.Open(ctx, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer smp.Close()
	if d := smp.OutDegree(1); d != 2 {
		t.Errorf("after a refresh vertex 1 has out-degree %d, want 2", d)
	}
}

// The hop's PPR alpha must be the one the walk tables are sampled at, or
// every PPR draw misses the table and degrades to uniform.
func TestSamplingPPRAlphaMatchesTheWalkTable(t *testing.T) {
	if sampling.PPRAlpha != WalkTableAlpha {
		t.Fatalf("sampling.PPRAlpha = %v, server.WalkTableAlpha = %v", sampling.PPRAlpha, WalkTableAlpha)
	}
}

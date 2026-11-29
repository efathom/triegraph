package server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/deltas"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// managedClusterNode is singleClusterNode on a managed store, whose
// entries carry commit timestamps.
func managedClusterNode(t *testing.T) *cluster.Node {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	cn, err := cluster.Open(cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		RaftDir: t.TempDir(), DataDir: t.TempDir(), ManagedStore: true,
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

// A trainer holding a vertex's feature row must see it go when the vertex
// goes, or it trains on a ghost. The engine has no vertex delete yet
// (Cypher DELETE is unsupported), so this deletes the rows a vertex
// delete must remove -- its stub and every property row -- the way one
// would, through the node's write path.
func TestDeletingAVertexReportsItsFeatureDeleted(t *testing.T) {
	cn := managedClusterNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cat, err := catalog.Open(cn.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	emb, err := cat.EnsureProp("emb")
	if err != nil {
		t.Fatal(err)
	}
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Hour, FeaturesDir: t.TempDir()})
	defer s.Close()
	const vid = 9
	if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(1, vid, emb), exec.EncodeValue(exec.Vector32([]float32{1, 2})))
	}); err != nil {
		t.Fatal(err)
	}
	if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.Delete(kv.VertexStubKey(1, vid)); err != nil {
			return err
		}
		return x.Delete(kv.VertexPropKey(1, vid, emb))
	}); err != nil {
		t.Fatal(err)
	}
	var wrote, deleted bool
	deadline := time.Now().Add(5 * time.Second)
	for !deleted && time.Now().Before(deadline) {
		es, _, _ := s.Ring(1).Since(0, 1<<20)
		for _, e := range es {
			if e.Kind == deltas.KindFeature && e.VID == vid && e.Prop == emb {
				if e.Del {
					deleted = wrote
				} else {
					wrote = len(e.Row) == 8 && e.Dims == 2
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !wrote || !deleted {
		t.Fatalf("feature written %v, then deleted %v; want both, in order", wrote, deleted)
	}
}

// deltas mirrors cluster's topology kinds by value; a drift would turn a
// split into a merge on the wire.
func TestDeltaBatchKeepsTheTopologyKind(t *testing.T) {
	for _, c := range []struct {
		in   cluster.TopologyKind
		want deltas.TopologyKind
	}{
		{cluster.TopologySplit, deltas.TopologySplit},
		{cluster.TopologyBorn, deltas.TopologyBorn},
		{cluster.TopologyMergedFrom, deltas.TopologyMergedFrom},
		{cluster.TopologyMergedInto, deltas.TopologyMergedInto},
	} {
		b := deltaBatch(cluster.ApplyEvent{PID: 3, TS: 9, NewestTS: 9, Topology: &cluster.Topology{Kind: c.in, Other: 4, At: 5}})
		if b.Topology == nil || b.Topology.Kind != c.want || b.Topology.Other != 4 || b.Topology.At != 5 || b.PID != 3 || b.TS != 9 || b.NewestTS != 9 {
			t.Errorf("deltaBatch(%v) = %+v", c.in, b)
		}
	}
}

// A catalog name can reach the store without passing through the shared
// handle (a loader registering it on this node, names a split carries). A
// group resolved through a handle opened before that must still be found,
// and a group nobody creates must not reload the catalog on every ask.
func TestPropIDFallsBackToTheStoreAndIsRateLimited(t *testing.T) {
	cn := managedClusterNode(t)
	if _, err := catalog.Open(cn.Store(), 1); err != nil { // the handle, before the name exists
		t.Fatal(err)
	}
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Hour, FeaturesDir: t.TempDir()})
	defer s.Close()
	// A fake clock: the rate limit is about elapsed time, which a loaded
	// runner must not be able to change.
	clock := time.Unix(1000, 0)
	s.now = func() time.Time { return clock }
	s.propRefreshEvery = time.Minute
	if _, ok, err := s.PropID(1, "late"); ok || err != nil {
		t.Fatalf("PropID before the name exists = %v, %v", ok, err)
	}
	if err := cn.Store().ApplyOpsAt(uint64(time.Now().UnixNano()),
		catalog.EntryOps(1, []catalog.Entry{{NS: 3, ID: 9, Name: "late"}})); err != nil {
		t.Fatal(err)
	}
	// Inside the interval the miss is not re-checked against the store.
	if _, ok, _ := s.PropID(1, "late"); ok {
		t.Fatal("a repeated miss went to the store inside the rate limit")
	}
	clock = clock.Add(time.Minute)
	if id, ok, err := s.PropID(1, "late"); !ok || err != nil || id != 9 {
		t.Fatalf("PropID after the name reached the store = %d, %v, %v; want 9", id, ok, err)
	}
	if s.PropName(1, 9) != "late" {
		t.Fatal("the handle was not updated")
	}
}

func TestPropMissesStayBounded(t *testing.T) {
	cn := managedClusterNode(t)
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Hour, FeaturesDir: t.TempDir()})
	defer s.Close()
	for i := range 3 * maxPropMisses {
		if _, _, err := s.PropID(1, fmt.Sprintf("g%d", i)); err != nil {
			t.Fatal(err)
		}
		if n := len(s.propMisses); n > maxPropMisses {
			t.Fatalf("%d misses remembered, cap %d", n, maxPropMisses)
		}
	}
}

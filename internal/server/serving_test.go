package server

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
)

// singleClusterNode is one voter hosting partition 1 in temp dirs, with a
// leader elected.
func singleClusterNode(t *testing.T) *cluster.Node {
	t.Helper()
	return singleClusterNodeWith(t, nil)
}

func singleClusterNodeWith(t *testing.T, tweak func(*cluster.Config)) *cluster.Node {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	cfg := cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		RaftDir: t.TempDir(), DataDir: t.TempDir(),
		Partitions: map[uint32]cluster.Partition{1: {Voters: []uint64{1}}},
		// Explicit: these tests were written against an unmanaged store,
		// and one partition defaults to managed.
		ManagedStore: cluster.StoreMode(false),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	cn, err := cluster.Open(cfg)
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
	if d := outDegree(smp, 1); d != 1 {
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
	if d := outDegree(smp, 1); d != 2 {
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

// Vector properties become a feature group at snapshot time; refs gather
// rows into a span of the group's file; Bytes streams them.
func TestServingBuildsFeatureGroupsFromVectorProperties(t *testing.T) {
	cn := singleClusterNode(t)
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
	name, _ := cat.EnsureProp("name")
	for v := uint64(1); v <= 3; v++ {
		vid := v
		if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
				return err
			}
			if err := x.Set(kv.VertexPropKey(1, vid, name), exec.EncodeValue(exec.Str("v"))); err != nil {
				return err
			}
			return x.Set(kv.VertexPropKey(1, vid, emb), exec.EncodeValue(exec.Vector32([]float32{float32(vid), 0.5})))
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: dir})
	defer s.Close()
	ref, release, err := s.Refs(ctx, 1, "emb", []uint64{3, 1, 9})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if ref.GetRows() != 2 || ref.GetDims() != 2 || ref.GetLength() != 16 || ref.GetDtype() != rpc.DType_FP32 {
		t.Fatalf("ref = %v", ref)
	}
	vids, _ := sampling.DecodeVIDs(ref.GetVids())
	if len(vids) != 2 || vids[0] != 3 || vids[1] != 1 {
		t.Errorf("ref vids = %v, want [3 1] (vid 9 has no row)", vids)
	}
	// The span is in the file, at the offset the ref names.
	g, err := features.Open(features.GroupPath(dir, 1, "emb", ref.GetGeneration()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	span := g.Bytes(ref.GetOffset(), ref.GetLength())
	if f := math.Float32frombits(binary.LittleEndian.Uint32(span[0:4])); f != 3 {
		t.Errorf("row 0 of the span starts with %v, want 3 (vid 3's row)", f)
	}
	if f := math.Float32frombits(binary.LittleEndian.Uint32(span[8:12])); f != 1 {
		t.Errorf("row 1 of the span starts with %v, want 1 (vid 1's row)", f)
	}
	if ref, _, err := s.Refs(ctx, 1, "name", []uint64{1}); err != nil || ref.GetRows() != 0 || ref.GetLength() != 0 {
		t.Errorf("a string property served as a feature group: %v, %v", ref, err)
	}
	if err := s.Bytes(ctx, "name", []uint64{1}, false, func(*rpc.FeatureBlock) error { return nil }); err == nil {
		t.Error("Bytes for a group no partition has succeeded")
	}

	var blocks []*rpc.FeatureBlock
	if err := s.Bytes(ctx, "emb", []uint64{2, 3}, false, func(b *rpc.FeatureBlock) error {
		blocks = append(blocks, b)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].GetRows() != 2 || len(blocks[0].GetTensor()) != 16 {
		t.Fatalf("blocks = %v", blocks)
	}
	if blocks[0].GetPartitionId() != 1 || blocks[0].GetSnapshotTs() != s.SnapshotTS(1) {
		t.Errorf("block names partition %d at ts %d, want partition 1 at its snapshot %d",
			blocks[0].GetPartitionId(), blocks[0].GetSnapshotTs(), s.SnapshotTS(1))
	}
	if f := math.Float32frombits(binary.LittleEndian.Uint32(blocks[0].GetTensor()[8:12])); f != 3 {
		t.Errorf("Bytes row 1 = %v, want 3", f)
	}

	// A refresh builds a new generation and the old file is gone.
	oldPath := g.Path()
	if _, err := s.Refresh(ctx, 1); err != nil {
		t.Fatal(err)
	}
	ref2, release2, err := s.Refs(ctx, 1, "emb", []uint64{1})
	if err != nil {
		t.Fatal(err)
	}
	release2()
	if ref2.GetGeneration() == ref.GetGeneration() {
		t.Error("a refresh kept the generation")
	}
	if _, err := os.Stat(oldPath); err == nil {
		t.Error("the previous generation's file was kept")
	}
}

// outDegree counts v's out-edges through the hop's Run surface.
func outDegree(smp sampling.LocalSampler, v uint64) int {
	d := 0
	smp.Run(v, func(n int, _ func(int) (uint64, uint16)) { d = n })
	return d
}

// A merge widens a partition with rows that name properties only the
// donor's catalog knew. A Serving that already served the acceptor holds
// the catalog it opened with; it must pick up the carried names, build the
// donor's vector group from them, and never hand a carried id to a new name.
func TestAMergeReachesALiveServingsCatalog(t *testing.T) {
	cn := singleClusterNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cat1, err := catalog.Open(cn.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat1.EnsureProp("name"); err != nil {
		t.Fatal(err)
	}
	write := func(pid uint32, vid uint64, prop uint16, val exec.Value) {
		t.Helper()
		if err := cn.Write(ctx, pid, func(x *kv.Txn) error {
			if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
				return err
			}
			return x.Set(kv.VertexPropKey(pid, vid, prop), exec.EncodeValue(val))
		}); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 10, 1, exec.Str("a"))
	write(1, 60, 1, exec.Str("b"))
	if err := cn.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	for cn.LeaderID(2) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: t.TempDir()})
	defer s.Close()
	// Serve the acceptor now: its catalog is opened here, before the merge.
	if _, err := s.Refresh(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// The donor creates a vector property the acceptor has never heard of.
	cat2, _ := catalog.Open(cn.Store(), 2)
	emb, err := cat2.EnsureProp("emb")
	if err != nil {
		t.Fatal(err)
	}
	write(2, 70, emb, exec.Vector32([]float32{7, 7}))
	write(2, 80, emb, exec.Vector32([]float32{8, 8}))

	if err := cn.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Refresh(ctx, 1); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := s.Bytes(ctx, "emb", []uint64{70, 80}, false, func(b *rpc.FeatureBlock) error {
		rows += int(b.GetRows())
		return nil
	}); err != nil || rows != 2 {
		t.Fatalf("after the merge GetFeatures returned %d rows, %v; want the donor's 2", rows, err)
	}

	node, err := s.Partition(1)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := node.Catalog().EnsureProp("brand-new")
	if err != nil {
		t.Fatal(err)
	}
	if fresh <= emb {
		t.Errorf("a new property got id %d, at or below the carried id %d", fresh, emb)
	}
	if got := node.Catalog().PropName(emb); got != "emb" {
		t.Errorf("the donor's id %d now names %q", emb, got)
	}
}

// A caller waiting behind another's rebuild of the same partition gives up
// when its own context ends: a rebuild can wait on Settle (a raft round
// trip, or a partition without quorum) and must not hold every sampler,
// feature pull and refresh of that partition past their deadlines.
func TestAWaitForARebuildInProgressHonoursTheContext(t *testing.T) {
	cn := singleClusterNode(t)
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond})
	defer s.Close()
	p, err := s.partition(1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := p.building.lock(ctx); err != nil { // a rebuild in progress
		t.Fatal(err)
	}
	defer p.building.unlock()
	for name, call := range map[string]func(context.Context) error{
		"open":    func(ctx context.Context) error { _, _, err := s.Open(ctx, 1, nil); return err },
		"refresh": func(ctx context.Context) error { _, err := s.Refresh(ctx, 1); return err },
	} {
		wctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		start := time.Now()
		err := call(wctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
			t.Errorf("%s behind a rebuild in progress: %v after %s, want its deadline", name, err, time.Since(start))
		}
	}
}

// A merged-away donor's ring is kept while its group is, for a subscriber
// that missed the merge, and dropped with the group: a ring per partition
// the node ever hosted would only grow.
func TestARetiredDonorsRingIsDropped(t *testing.T) {
	cn := singleClusterNodeWith(t, func(c *cluster.Config) { c.DonorRetention = 300 * time.Millisecond })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := cn.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	for cn.LeaderID(2) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	s := NewServing(cn, nil, ServingOptions{FeaturesDir: t.TempDir()})
	defer s.Close()
	s.Ring(2) // the donor has a ring while it is hosted
	if err := cn.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for slices.Contains(s.Partitions(), 2) {
		if time.Now().After(deadline) {
			t.Fatalf("the retired donor's ring is still held: %v", s.Partitions())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A snapshot build outlives the call that started it. RPCs are capped at
// rpc.MaxDeadline (30 s) and a products-sized partition takes longer than
// that to build: a build cancelled with its caller would never finish.
func TestASnapshotBuildFinishesAfterItsCallerGivesUp(t *testing.T) {
	cn := singleClusterNode(t)
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond})
	defer s.Close()
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := s.Open(gone, 1, nil); err == nil {
		t.Fatal("Open with a cancelled context succeeded")
	}
	p, err := s.partition(1)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !p.built.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the first build stopped when its caller went away")
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	if err := p.building.lock(ctx); err != nil {
		t.Fatal(err)
	}
	first := p.lastBuild
	p.building.unlock()
	time.Sleep(time.Millisecond)
	if _, err := s.Refresh(gone, 1); err == nil {
		t.Fatal("Refresh with a cancelled context succeeded")
	}
	for {
		if err := p.building.lock(ctx); err != nil {
			t.Fatal("the refresh stopped when its caller went away")
		}
		again := p.lastBuild
		p.building.unlock()
		if again.After(first) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Callers that give up on a build in progress share it rather than each
// leaving a goroutine queued behind it: retries during a slow (or stuck)
// build must not grow without bound.
func TestAbandonedWaitersShareOneBuild(t *testing.T) {
	cn := singleClusterNode(t)
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond})
	defer s.Close()
	p, err := s.partition(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.building.lock(context.Background()); err != nil { // a build in progress
		t.Fatal(err)
	}
	before := runtime.NumGoroutine()
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		_, _, _ = s.Open(ctx, 1, nil)
		_, _ = s.Refresh(ctx, 1)
		cancel()
	}
	grew := runtime.NumGoroutine() - before
	p.building.unlock()
	if grew > 4 {
		t.Fatalf("100 abandoned calls left %d goroutines behind; want at most one build per kind", grew)
	}
}

// A feature-group build is a full scan of the partition's vector rows; it
// must stop with its context, or Close waits out the whole scan.
func TestAFeatureGroupBuildStopsWithItsContext(t *testing.T) {
	cn := singleClusterNode(t)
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
	if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, 1, []uint16{7}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(1, 1, emb), exec.EncodeValue(exec.Vector32([]float32{1, 2})))
	}); err != nil {
		t.Fatal(err)
	}
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: t.TempDir()})
	defer s.Close()
	if _, err := s.ensureSnapshot(ctx, 1); err != nil {
		t.Fatal(err)
	}
	p, err := s.partition(1)
	if err != nil {
		t.Fatal(err)
	}
	gone, stop := context.WithCancel(context.Background())
	stop()
	if err := p.building.lock(ctx); err != nil {
		t.Fatal(err)
	}
	defer p.building.unlock()
	if err := s.buildGroups(gone, p); !errors.Is(err, context.Canceled) {
		t.Fatalf("buildGroups with a cancelled context = %v, want context.Canceled", err)
	}
}

// Close while a detached build runs: the build ends, Close returns
// promptly, and nothing touches the closed node (go test -race).
func TestCloseDuringADetachedBuild(t *testing.T) {
	cn := singleClusterNode(t)
	for i := 0; i < 20; i++ {
		s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: t.TempDir()})
		gone, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, _ = s.Open(gone, 1, nil) // starts a detached build and returns
		done := make(chan struct{})
		go func() { s.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d: Close did not return while a build ran", i)
		}
		s.mu.Lock()
		left := len(s.parts)
		s.mu.Unlock()
		if left != 0 {
			t.Fatalf("round %d: %d partitions still attached after Close", i, left)
		}
	}
}

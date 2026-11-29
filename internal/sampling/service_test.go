package sampling

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/deltas"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// fakeLocal serves partition 1 from fakeSampler at snapshot ts 100.
type fakeLocal struct{ s fakeSampler }

func (f fakeLocal) Hosts(pid uint32) bool            { return pid == 1 }
func (f fakeLocal) Hosted() []uint32                 { return []uint32{1} }
func (f fakeLocal) Range(uint32) (kv.VIDRange, bool) { return kv.VIDRange{}, false }
func (f fakeLocal) Open(_ context.Context, pid uint32, _ []uint16) (LocalSampler, uint64, error) {
	if pid != 1 {
		return nil, 0, errors.New("not hosted")
	}
	return f.s, 100, nil
}

type oneRouter struct{}

func (oneRouter) Route(context.Context, uint64) (uint32, error) { return 1, nil }
func (oneRouter) Serve(context.Context, uint32) (uint64, error) { return 1, nil }
func (oneRouter) Invalidate()                                   {}

// newService is a bound service for tests.
func newService(local Local, router Router, opts Options, bind ...func(*Binding)) *Service {
	svc := NewService(opts)
	b := Binding{Local: local, Router: router}
	for _, f := range bind {
		f(&b)
	}
	svc.Bind(b)
	return svc
}

func startService(t *testing.T, svc *Service) rpc.SamplingClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	svc.Register(g)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return rpc.NewSamplingClient(conn)
}

func collect(t *testing.T, stream rpc.Sampling_SampleNeighborsClient) []*rpc.SampleBlock {
	t.Helper()
	var out []*rpc.SampleBlock
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
	}
}

func TestTwoHopSampleOverOnePartition(t *testing.T) {
	deg := map[uint64]int{1: 2, 11: 3, 12: 0}
	svc := newService(fakeLocal{fakeSampler{deg: deg}}, oneRouter{}, Options{Self: 1})
	cl := startService(t, svc)
	stream, err := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1}, Fanout: []uint32{2, 2}, Seed: 5, WithReplacement: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks := collect(t, stream)
	if len(blocks) != 2 {
		t.Fatalf("%d blocks, want one per hop", len(blocks))
	}
	e0, _ := DecodeEdges(blocks[0].GetEdges())
	if len(e0) != 2 {
		t.Fatalf("hop 0 has %d edges, want 2", len(e0))
	}
	f1, _ := DecodeVIDs(blocks[1].GetFrontier())
	// hop 1's frontier is hop 0's distinct dsts, in ascending order
	for i := 1; i < len(f1); i++ {
		if f1[i] <= f1[i-1] {
			t.Errorf("frontier not sorted/deduped: %v", f1)
		}
	}
	e1, _ := DecodeEdges(blocks[1].GetEdges())
	for _, e := range e1 {
		if e.Seed != 1 || e.Hop != 1 {
			t.Errorf("hop-1 edge %+v: seed and hop must trace back to seed 1", e)
		}
	}
	if len(blocks[0].GetSnapshots()) != 1 || blocks[0].GetSnapshots()[0].GetSnapshotTs() != 100 {
		t.Errorf("snapshots = %v, want partition 1 at 100", blocks[0].GetSnapshots())
	}
}

func TestSnapshotOlderThanAskedIsRefused(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, Options{Self: 1})
	cl := startService(t, svc)
	stream, err := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1}, Fanout: []uint32{1}, Ts: 101,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FAILED_PRECONDITION", err)
	}
	// At or below the snapshot is served.
	stream, _ = cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1}, Fanout: []uint32{1}, Ts: 100,
	})
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("ts == snapshot refused: %v", err)
	}
}

func TestQuotaRefusesAnOversizedRequest(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, Options{Self: 1, MaxDraws: 10})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1, 2, 3}, Fanout: []uint32{5},
	})
	if _, err := stream.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("got %v, want RESOURCE_EXHAUSTED", err)
	}
}

func TestUnboundServiceIsUnavailable(t *testing.T) {
	svc := NewService(Options{Self: 1})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v, want UNAVAILABLE before Bind", err)
	}
	svc.Bind(Binding{Local: fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, Router: oneRouter{}})
	stream, _ = cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("after Bind: %v", err)
	}
}

// A hop over a partition this node does not hold, with no fan-out.
type twoRouter struct{}

func (twoRouter) Route(_ context.Context, vid uint64) (uint32, error) { return uint32(1 + vid%2), nil }
func (twoRouter) Serve(context.Context, uint32) (uint64, error)       { return 2, nil }
func (twoRouter) Invalidate()                                         {}

func TestRemotePartitionWithoutFanOutIsUnavailable(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1, 2: 1}}}, twoRouter{}, Options{Self: 1})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1, 2}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v, want UNAVAILABLE", err)
	}
}

// Fan-out through a second in-process service: node 1 coordinates, node 2
// holds partition 2 (vids that are even).
type localFor struct {
	pid uint32
	s   fakeSampler
	ts  uint64
}

func (l localFor) Hosts(pid uint32) bool            { return pid == l.pid }
func (l localFor) Hosted() []uint32                 { return []uint32{l.pid} }
func (l localFor) Range(uint32) (kv.VIDRange, bool) { return kv.VIDRange{}, false }
func (l localFor) Open(_ context.Context, pid uint32, _ []uint16) (LocalSampler, uint64, error) {
	if pid != l.pid {
		return nil, 0, errors.New("not hosted")
	}
	return l.s, l.ts, nil
}

func TestHopsFanOutToThePeerHoldingThePartition(t *testing.T) {
	deg := map[uint64]int{1: 2, 2: 2}
	remote := newService(localFor{pid: 2, s: fakeSampler{deg: deg}, ts: 7}, twoRouter{}, Options{Self: 2})
	remoteCl := startService(t, remote)
	svc := newService(localFor{pid: 1, s: fakeSampler{deg: deg}, ts: 9}, twoRouter{}, Options{Self: 1},
		func(b *Binding) {
			b.Peer = func(node uint64) (rpc.SamplingClient, error) {
				if node != 2 {
					return nil, errors.New("unknown node")
				}
				return remoteCl, nil
			}
		})
	cl := startService(t, svc)
	stream, err := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1, 2}, Fanout: []uint32{2}, Seed: 3, WithReplacement: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks := collect(t, stream)
	if len(blocks) != 1 {
		t.Fatalf("%d blocks", len(blocks))
	}
	edges, _ := DecodeEdges(blocks[0].GetEdges())
	per := map[uint64]int{}
	for _, e := range edges {
		per[e.Src]++
	}
	if per[1] != 2 || per[2] != 2 {
		t.Errorf("draws per seed = %v, want 2 each (one local, one remote)", per)
	}
	snaps := blocks[0].GetSnapshots()
	if len(snaps) != 2 || snaps[0].GetPartitionId() != 1 || snaps[0].GetSnapshotTs() != 9 ||
		snaps[1].GetPartitionId() != 2 || snaps[1].GetSnapshotTs() != 7 {
		t.Errorf("snapshots = %v", snaps)
	}
	// Fan-out and coordination agree byte for byte on a replay.
	stream2, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1, 2}, Fanout: []uint32{2}, Seed: 3, WithReplacement: true,
	})
	again := collect(t, stream2)
	if string(again[0].GetEdges()) != string(blocks[0].GetEdges()) {
		t.Error("a replayed request produced different bytes")
	}
}

func TestNextFrontierIsDistinctAscendingWithFirstSeed(t *testing.T) {
	f, s := nextFrontier([]Edge{{Seed: 5, Dst: 9}, {Seed: 6, Dst: 3}, {Seed: 7, Dst: 9}, {Seed: 8, Dst: 3}})
	if len(f) != 2 || f[0] != 3 || f[1] != 9 || s[0] != 6 || s[1] != 5 {
		t.Errorf("frontier %v seeds %v", f, s)
	}
	if f, _ := nextFrontier(nil); f != nil {
		t.Errorf("empty hop gave %v", f)
	}
}

func TestCostSaturatesInsteadOfOverflowing(t *testing.T) {
	if c := cost(1024, []uint32{25, 10}); c != 256000 {
		t.Errorf("cost = %d", c)
	}
	if c := cost(1<<20, []uint32{1 << 30, 1 << 30, 1 << 30}); c != 1<<40 {
		t.Errorf("overflowing cost = %d, want the cap", c)
	}
}

// fakeFeatures has a row for every vid it is asked about and records the
// asks; Bytes serves one block per call.
type fakeFeatures struct{ asked [][]uint64 }

func (f *fakeFeatures) Refs(_ context.Context, pid uint32, group string, vids []uint64) (*rpc.FeatureRef, func(), error) {
	f.asked = append(f.asked, vids)
	return &rpc.FeatureRef{PartitionId: pid, Group: group, Generation: 1, Rows: uint32(len(vids)), Dims: 2,
		Vids: EncodeVIDs(vids)}, func() {}, nil
}

func (f *fakeFeatures) Bytes(_ context.Context, group string, vids []uint64, peer bool, emit func(*rpc.FeatureBlock) error) error {
	if group == "remote" {
		if peer {
			return ErrFeaturesMoved
		}
		return ErrFeaturesRemote
	}
	return emit(&rpc.FeatureBlock{Rows: uint32(len(vids)), Dims: 2, Vids: EncodeVIDs(vids), Tensor: make([]byte, 8*len(vids))})
}

func TestBlocksCarryOneRefPerGroupAndPartition(t *testing.T) {
	deg := map[uint64]int{1: 2, 2: 2, 11: 1, 12: 1, 21: 1, 22: 1}
	ff := &fakeFeatures{}
	svc := newService(fakeLocal{fakeSampler{deg: deg}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Features = ff })
	cl := startService(t, svc)
	stream, err := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{2, 1, 1}, Fanout: []uint32{2, 1}, Seed: 5, FeatureGroups: []string{"emb", "pos"},
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks := collect(t, stream)
	if len(blocks) != 2 {
		t.Fatalf("%d blocks", len(blocks))
	}
	// Hop 0: refs over the deduped seeds, one per group.
	refs := blocks[0].GetFeatures()
	if len(refs) != 2 || refs[0].GetGroup() != "emb" || refs[1].GetGroup() != "pos" || refs[0].GetRows() != 2 {
		t.Fatalf("hop 0 refs = %v", refs)
	}
	if got, _ := DecodeVIDs(refs[0].GetVids()); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("hop 0 ref vids = %v, want the deduped seeds", got)
	}
	// Last hop: refs cover its frontier AND its dsts.
	f1, _ := DecodeVIDs(blocks[1].GetFrontier())
	e1, _ := DecodeEdges(blocks[1].GetEdges())
	leaves, _ := nextFrontier(e1)
	want := union(f1, leaves)
	got, _ := DecodeVIDs(blocks[1].GetFeatures()[0].GetVids())
	if len(got) != len(want) {
		t.Errorf("last block ref vids = %v, want frontier ∪ dsts = %v", got, want)
	}
	for i := range got {
		if i < len(want) && got[i] != want[i] {
			t.Errorf("last block ref vids = %v, want %v", got, want)
			break
		}
	}
}

func TestGetFeaturesStreamsBlocksAndInvalidVectorColumnIsRefused(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Features = &fakeFeatures{} })
	cl := startService(t, svc)
	stream, err := cl.GetFeatures(context.Background(), &rpc.FeatureRequest{Group: "emb", Vids: EncodeVIDs([]uint64{3, 4})})
	if err != nil {
		t.Fatal(err)
	}
	blk, err := stream.Recv()
	if err != nil || blk.GetRows() != 2 || len(blk.GetTensor()) != 16 {
		t.Fatalf("block = %v, %v", blk, err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Errorf("after the last block: %v", err)
	}
	stream, _ = cl.GetFeatures(context.Background(), &rpc.FeatureRequest{Group: "emb", Vids: []byte{1, 2, 3}})
	if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a malformed vid column: %v, want INVALID_ARGUMENT", err)
	}
}

// A peer asks for rows on behalf of a node whose map of the cluster may be
// stale. A vid this node does not host is that node's cue to re-resolve,
// OUT_OF_RANGE -- not UNAVAILABLE, which would say this node is down.
func TestAPeerFeatureCallForAnUnhostedVidIsOutOfRange(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Features = &fakeFeatures{} })
	cl := startService(t, svc)
	stream, err := cl.GetFeatures(context.Background(), &rpc.FeatureRequest{
		Group: "remote", Vids: EncodeVIDs([]uint64{3}), Peer: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.OutOfRange {
		t.Errorf("a peer asking for an unhosted vid: %v, want OUT_OF_RANGE", err)
	}
}

// An external caller is never told UNIMPLEMENTED for a vid that lives
// elsewhere: the node relays it. When it cannot -- here the source keeps
// saying the partition is not its own, and no peer is configured -- the
// honest answer is UNAVAILABLE.
func TestAnExternalCallStillNeverSaysUnimplementedForARemoteVid(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Features = &fakeFeatures{} })
	cl := startService(t, svc)
	stream, err := cl.GetFeatures(context.Background(), &rpc.FeatureRequest{
		Group: "remote", Vids: EncodeVIDs([]uint64{3})})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if c := status.Code(err); c != codes.Unavailable {
		t.Errorf("an external call for a remote vid: %v, want UNAVAILABLE (never UNIMPLEMENTED)", err)
	}
}

func TestFeatureGroupsWithoutASourceAreUnimplemented(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, Options{Self: 1})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1}, Fanout: []uint32{1}, FeatureGroups: []string{"emb"},
	})
	if _, err := stream.Recv(); status.Code(err) != codes.Unimplemented {
		t.Errorf("got %v, want UNIMPLEMENTED", err)
	}
}

// fakeDeltas is a Hub over fakeLocal's partition 1 at snapshot 100.
type fakeDeltas struct {
	hub         *deltas.Hub
	unmanagedTS bool
	waits       *atomic.Int64 // counts Wait calls when set
}

func (f fakeDeltas) Partitions() []uint32         { return f.hub.Partitions() }
func (f fakeDeltas) Timestamped() bool            { return !f.unmanagedTS }
func (f fakeDeltas) Ring(pid uint32) *deltas.Ring { return f.hub.Ring(pid) }
func (f fakeDeltas) Wait(ctx context.Context, cursors map[uint32]uint64) error {
	if f.waits != nil {
		f.waits.Add(1)
	}
	return f.hub.Wait(ctx, cursors)
}
func (f fakeDeltas) SnapshotTS(uint32) uint64 { return 100 }

func TestSubscribeDeltasStreamsChangesAndResyncs(t *testing.T) {
	hub := deltas.NewHub(4 * deltas.EntryBytes)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 0, PartitionIds: []uint32{1}})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{{TS: 101, Src: 1, Dst: 2, EType: 3}, {TS: 101, Src: 1, Dst: 3, EType: 3, Del: true}})
	d, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ins, _ := DecodeEdges(d.GetInserted())
	del, _ := DecodeEdges(d.GetDeleted())
	if d.GetTs() != 101 || d.GetPartitionId() != 1 || d.GetResync() || d.GetSnapshotTs() != 100 ||
		len(ins) != 1 || ins[0].Src != 1 || ins[0].Dst != 2 || ins[0].Seed != 1 || len(del) != 1 || del[0].Dst != 3 {
		t.Fatalf("delta = %v (ins %v del %v)", d, ins, del)
	}
	// The stream waits for more, then delivers it.
	go func() {
		time.Sleep(20 * time.Millisecond)
		hub.Ring(1).Append([]deltas.Entry{{TS: 102, Src: 5, Dst: 6}})
	}()
	d, err = stream.Recv()
	if err != nil || d.GetTs() != 102 {
		t.Fatalf("second delta: %v, %v", d, err)
	}

	// Overflow the 4-entry ring, then subscribe from before it: resync.
	for ts := uint64(103); ts < 110; ts++ {
		hub.Ring(1).Append([]deltas.Entry{{TS: ts, Src: ts}})
	}
	late, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 101})
	if err != nil {
		t.Fatal(err)
	}
	d, err = late.Recv()
	if err != nil || !d.GetResync() || d.GetSnapshotTs() != 100 {
		t.Fatalf("a subscriber behind the ring: %v, %v; want resync from snapshot 100", d, err)
	}
	// A partition this node does not hold is refused.
	bad, _ := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{PartitionIds: []uint32{9}})
	if _, err := bad.Recv(); status.Code(err) != codes.NotFound {
		t.Errorf("unhosted partition: %v, want NOT_FOUND", err)
	}
}

// A ring that has lost everything (born after history, or reset by a
// snapshot install) reports the resync once and then serves what lands
// after the loss; a second lap reports again.
func TestSubscribeDeltasReportsEveryLoss(t *testing.T) {
	hub := deltas.NewHub(4 * deltas.EntryBytes)
	hub.Reset(1, 50)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 10, PartitionIds: []uint32{1}})
	if err != nil {
		t.Fatal(err)
	}
	d, err := stream.Recv()
	if err != nil || !d.GetResync() {
		t.Fatalf("first delta = %v, %v; want a resync for a ring born at 50", d, err)
	}
	hub.Ring(1).Append([]deltas.Entry{{TS: 51, Src: 1}})
	d, err = stream.Recv()
	if err != nil || d.GetResync() || d.GetTs() != 51 {
		t.Fatalf("after the resync: %v, %v; want entry 51 with no resync", d, err)
	}
	// Lap the 4-entry ring while the subscriber is not reading.
	var es []deltas.Entry
	for ts := uint64(52); ts < 70; ts++ {
		es = append(es, deltas.Entry{TS: ts, Src: ts})
	}
	hub.Ring(1).Append(es)
	d, err = stream.Recv()
	if err != nil || !d.GetResync() {
		t.Fatalf("lapped subscriber got %v, %v; want a second resync", d, err)
	}
}

func TestSubscribeDeltasRefusesAnUnmanagedStore(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: deltas.NewHub(4 * deltas.EntryBytes), unmanagedTS: true} })
	cl := startService(t, svc)
	stream, _ := cl.SubscribeDeltas(context.Background(), &rpc.DeltaSubscription{PartitionIds: []uint32{1}})
	if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("got %v, want FAILED_PRECONDITION", err)
	}
}

// splitLocal is partition 1 that has just split at cut: it still holds a
// Ring with every vertex, but owns only those below cut.
type splitLocal struct {
	s   fakeSampler
	cut uint64
}

func (l splitLocal) Hosts(pid uint32) bool { return pid == 1 }
func (l splitLocal) Hosted() []uint32      { return []uint32{1} }
func (l splitLocal) Range(pid uint32) (kv.VIDRange, bool) {
	if pid != 1 {
		return kv.VIDRange{}, false
	}
	return kv.VIDRange{Lo: 0, Hi: l.cut}, true
}
func (l splitLocal) Open(context.Context, uint32, []uint16) (LocalSampler, uint64, error) {
	return l.s, 1, nil
}

// staleRouter routes everything to partition 1 until invalidated, then
// (when it learns) sends vids at or above cut to partition 2 on node 2.
type staleRouter struct {
	cut         uint64
	learns      bool
	invalidated int
}

func (r *staleRouter) Route(_ context.Context, vid uint64) (uint32, error) {
	if r.invalidated > 0 && r.learns && vid >= r.cut {
		return 2, nil
	}
	return 1, nil
}
func (r *staleRouter) Serve(context.Context, uint32) (uint64, error) { return 2, nil }
func (r *staleRouter) Invalidate()                                   { r.invalidated++ }

// A partition asked for vertices its range no longer holds says so, and
// the coordinator re-routes them through a fresh directory: the block
// still tiles the frontier. A directory that stays stale fails the hop
// rather than answering short.
func TestASplitMidRequestIsReroutedNotAnsweredShort(t *testing.T) {
	deg := map[uint64]int{1: 1, 2: 1, 10: 1, 11: 1}
	holder := newService(localFor{pid: 2, s: fakeSampler{deg: deg}, ts: 7}, &staleRouter{}, Options{Self: 2})
	holderCl := startService(t, holder)
	for _, learns := range []bool{true, false} {
		router := &staleRouter{cut: 10, learns: learns}
		svc := newService(splitLocal{s: fakeSampler{deg: deg}, cut: 10}, router, Options{Self: 1},
			func(b *Binding) {
				b.Peer = func(uint64) (rpc.SamplingClient, error) { return holderCl, nil }
			})
		cl := startService(t, svc)
		stream, err := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
			Seeds: []uint64{1, 2, 10, 11}, Fanout: []uint32{1}, Seed: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		b, err := stream.Recv()
		if !learns {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("stale directory: got %v, want UNAVAILABLE rather than a short block", err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("directory that learns: %v", err)
		}
		if router.invalidated != 1 {
			t.Errorf("directory invalidated %d times, want once", router.invalidated)
		}
		edges, _ := DecodeEdges(b.GetEdges())
		per := map[uint64]bool{}
		for _, e := range edges {
			per[e.Seed] = true
		}
		if len(per) != 4 {
			t.Errorf("seeds with an edge: %v, want all four after the re-route", per)
		}
		snaps := b.GetSnapshots()
		if len(snaps) != 2 || snaps[0].GetPartitionId() != 1 || snaps[1].GetPartitionId() != 2 {
			t.Errorf("snapshots = %v, want partitions 1 and 2", snaps)
		}
	}
}

// A routing failure that is not "no partition holds it" fails the hop;
// a vertex outside every range is dropped and counted.
type failingRouter struct{ err error }

func (r failingRouter) Route(_ context.Context, vid uint64) (uint32, error) {
	if vid == 99 {
		return 0, r.err
	}
	return 1, nil
}
func (failingRouter) Serve(context.Context, uint32) (uint64, error) { return 1, nil }
func (failingRouter) Invalidate()                                   {}

func TestUnroutableVerticesAreCountedButDirectoryFailuresFail(t *testing.T) {
	deg := map[uint64]int{1: 1, 99: 1}
	svc := newService(fakeLocal{fakeSampler{deg: deg}}, failingRouter{err: fmt.Errorf("%w: 99", pd.ErrNoRoute)}, Options{Self: 1})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1, 99}, Fanout: []uint32{1}})
	b, err := stream.Recv()
	if err != nil || b.GetUnrouted() != 1 {
		t.Fatalf("block = %v, %v; want one unrouted vertex", b, err)
	}
	edges, _ := DecodeEdges(b.GetEdges())
	if len(edges) != 1 || edges[0].Seed != 1 {
		t.Errorf("edges = %v, want only seed 1's", edges)
	}
	svc = newService(fakeLocal{fakeSampler{deg: deg}}, failingRouter{err: errors.New("pd: directory unavailable")}, Options{Self: 1})
	cl = startService(t, svc)
	stream, _ = cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1, 99}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("directory failure: %v, want UNAVAILABLE", err)
	}
}

// RefreshSnapshot inside the rate limit answers OK with the snapshot the
// node has and says it did not rebuild.
type refreshLocal struct {
	fakeLocal
	calls int
}

func (r *refreshLocal) Refresh(context.Context, uint32) (uint64, error) {
	r.calls++
	if r.calls > 1 {
		return 100, fmt.Errorf("%w: just now", ErrRefreshTooSoon)
	}
	return 200, nil
}

func TestRefreshSnapshotReportsTheTimestampWhenRateLimited(t *testing.T) {
	rl := &refreshLocal{fakeLocal: fakeLocal{fakeSampler{deg: map[uint64]int{}}}}
	svc := newService(rl, oneRouter{}, Options{Self: 1})
	cl := startService(t, svc)
	resp, err := cl.RefreshSnapshot(context.Background(), &rpc.RefreshRequest{PartitionId: 1})
	if err != nil || !resp.GetRebuilt() || resp.GetSnapshotTs() != 200 {
		t.Fatalf("first refresh: %v, %v", resp, err)
	}
	resp, err = cl.RefreshSnapshot(context.Background(), &rpc.RefreshRequest{PartitionId: 1})
	if err != nil || resp.GetRebuilt() || resp.GetSnapshotTs() != 100 || resp.GetReason() == "" {
		t.Fatalf("rate-limited refresh: %v, %v; want OK, not rebuilt, ts 100, a reason", resp, err)
	}
	if _, err := cl.RefreshSnapshot(context.Background(), &rpc.RefreshRequest{PartitionId: 9}); status.Code(err) != codes.NotFound {
		t.Errorf("unhosted partition: %v", err)
	}
}

// A close on an idle partition moves L with nothing to say: the stream
// takes the new cursor and sends nothing, and it does not spin on a Wait
// that wakes on L.
func TestSubscribeDeltasRidesOverACloseQuietly(t *testing.T) {
	hub := deltas.NewHub(16 * deltas.EntryBytes)
	waits := &atomic.Int64{}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, waits: waits} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan *rpc.GraphDelta, 8)
	go func() {
		for {
			d, err := stream.Recv()
			if err != nil {
				return
			}
			got <- d
		}
	}()
	for ts := uint64(101); ts <= 105; ts++ {
		hub.Apply(deltas.Batch{PID: 1, TS: ts, NewestTS: ts})
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	select {
	case d := <-got:
		t.Fatalf("a close was sent: %v", d)
	default:
	}
	// One Wait to start and one per close; a spin would be thousands.
	if n := waits.Load(); n > 10 {
		t.Fatalf("%d Waits over 5 closes: the stream spins on L", n)
	}
	// What lands after the closes is delivered.
	hub.Apply(deltas.Batch{PID: 1, TS: 106, NewestTS: 106, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, 2, 0)}}})
	select {
	case d := <-got:
		if d.GetTs() != 106 || d.GetResync() {
			t.Fatalf("after the closes: %v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an edge after the closes was not delivered")
	}
}

// A ring whose birth could not be dated (Reset at deltas.Undated) tells a
// subscriber to resync, and still delivers what lands afterwards: the
// cursor must not jump to the undated loss, where nothing can follow it.
func TestSubscribeDeltasRecoversFromAnUndatedBirth(t *testing.T) {
	hub := deltas.NewHub(16 * deltas.EntryBytes)
	hub.Reset(1, deltas.Undated)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 10, PartitionIds: []uint32{1}})
	if err != nil {
		t.Fatal(err)
	}
	d, err := stream.Recv()
	if err != nil || !d.GetResync() {
		t.Fatalf("first delta = %v, %v; want a resync for an undated birth", d, err)
	}
	hub.Apply(deltas.Batch{PID: 1, TS: 51, NewestTS: 51, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, 2, 0)}}})
	for {
		d, err = stream.Recv()
		if err != nil {
			t.Fatalf("waiting for entry 51: %v", err)
		}
		if ins, _ := DecodeEdges(d.GetInserted()); len(ins) == 1 && d.GetTs() == 51 {
			return
		}
	}
}

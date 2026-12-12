package sampling

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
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

func (oneRouter) Route(context.Context, uint64) (uint32, error)       { return 1, nil }
func (oneRouter) Serve(context.Context, uint32) (uint64, error)       { return 1, nil }
func (oneRouter) Invalidate()                                         {}
func (oneRouter) Partitions(context.Context) ([]PartitionInfo, error) { return infos(1), nil }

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
func (twoRouter) Partitions(context.Context) ([]PartitionInfo, error) { return infos(1, 2), nil }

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
	props       *propSet // nil: the one "emb" group, always known
	unmanagedTS bool
	waits       *atomic.Int64 // counts Wait calls when set
}

// embProp is the property id fakeDeltas gives the "emb" group.
const embProp = 5

// propSet is a catalog whose names appear in the store (pending) before the
// handle sees them (known): RefreshCatalog is what moves one to the other.
type propSet struct {
	mu        sync.Mutex
	known     map[string]uint16
	pending   map[string]uint16
	refreshes int
	// byID names ids that PropID will not find by name: a registry that
	// said "absent" a moment ago, while the row's own name came with it.
	byID map[uint16]string
	// nameErr is what PropName fails with, when set.
	nameErr error
}

func (f fakeDeltas) PropID(_ uint32, name string) (uint16, bool, error) {
	if f.props == nil {
		return embProp, name == "emb", nil
	}
	f.props.mu.Lock()
	defer f.props.mu.Unlock()
	id, ok := f.props.known[name]
	return id, ok, nil
}

func (f fakeDeltas) PropName(_ uint32, id uint16) (string, error) {
	if f.props == nil {
		return "emb", nil
	}
	f.props.mu.Lock()
	defer f.props.mu.Unlock()
	if f.props.nameErr != nil {
		return "", f.props.nameErr
	}
	for n, i := range f.props.known {
		if i == id {
			return n, nil
		}
	}
	return f.props.byID[id], nil
}

func (f fakeDeltas) RefreshCatalog(uint32) error {
	if f.props == nil {
		return nil
	}
	f.props.mu.Lock()
	defer f.props.mu.Unlock()
	f.props.refreshes++
	for n, i := range f.props.pending {
		f.props.known[n] = i
	}
	f.props.pending = nil
	return nil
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
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 0, PartitionIds: []uint32{1}, Local: true})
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
	late, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 101, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err = late.Recv()
	if err != nil || !d.GetResync() || d.GetSnapshotTs() != 100 {
		t.Fatalf("a subscriber behind the ring: %v, %v; want resync from snapshot 100", d, err)
	}
	// A partition this node does not hold is refused.
	bad, _ := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{PartitionIds: []uint32{9}, Local: true})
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
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 10, PartitionIds: []uint32{1}, Local: true})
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

// A loss dated above L -- a snapshot installed, or a ring born, while a
// transaction's lock holds L back -- is reported once, and the cursor stays
// at L: the lock's commit can still land below the loss, and must reach the
// subscriber.
func TestALossAboveLDoesNotSkipALateCommit(t *testing.T) {
	hub := deltas.NewHub(16 * deltas.EntryBytes)
	edge := func(ts, newest, dst uint64) {
		hub.Apply(deltas.Batch{PID: 1, TS: ts, NewestTS: newest, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, dst, 0)}}})
	}
	edge(40, 40, 40)
	hub.Reset(1, 60) // installed through 60; a lock still holds L at 40
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 40, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := stream.Recv()
	if err != nil || !d.GetResync() {
		t.Fatalf("first delta = %v, %v; want a resync for the loss through 60", d, err)
	}
	if d.GetClosedTs() > 40 {
		t.Fatalf("resync closed_ts = %d, past L=40", d.GetClosedTs())
	}
	edge(50, 70, 50) // the held transaction commits at 50
	d, err = stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ins, _ := DecodeEdges(d.GetInserted())
	if d.GetResync() || d.GetTs() != 50 || len(ins) != 1 || ins[0].Dst != 50 {
		t.Fatalf("after the resync: %v (ins %v); want the commit at 50, no second resync", d, ins)
	}
}

// A second loss dated below one already reported -- the held commit,
// evicted before L let the subscriber read it -- leaves the ring's
// EvictedTS where it was, and must still be reported.
func TestALossBelowAReportedLossIsStillReported(t *testing.T) {
	hub := deltas.NewHub(4 * deltas.EntryBytes)
	edge := func(ts, newest, dst uint64) {
		hub.Apply(deltas.Batch{PID: 1, TS: ts, NewestTS: newest, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, dst, 0)}}})
	}
	edge(40, 40, 40)
	hub.Reset(1, 60) // installed through 60; a lock still holds L at 40
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 40, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	if d, err := stream.Recv(); err != nil || !d.GetResync() {
		t.Fatalf("first delta = %v, %v; want a resync for the loss through 60", d, err)
	}
	// The held transaction commits at 50 while another lock keeps L at 40,
	// and newer writes lap the 4-entry ring before L moves: 50 is lost.
	edge(50, 40, 50)
	for ts := uint64(61); ts <= 64; ts++ {
		edge(ts, 40, ts)
	}
	hub.Apply(deltas.Batch{PID: 1, TS: 100, NewestTS: 100})
	d, err := stream.Recv()
	if err != nil || !d.GetResync() {
		t.Fatalf("after losing the commit at 50: %v, %v; want a second resync", d, err)
	}
}

func TestSubscribeDeltasRefusesAnUnmanagedStore(t *testing.T) {
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: deltas.NewHub(4 * deltas.EntryBytes), unmanagedTS: true} })
	cl := startService(t, svc)
	stream, _ := cl.SubscribeDeltas(context.Background(), &rpc.DeltaSubscription{PartitionIds: []uint32{1}, Local: true})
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
func (r *staleRouter) Serve(context.Context, uint32) (uint64, error)       { return 2, nil }
func (r *staleRouter) Invalidate()                                         { r.invalidated++ }
func (r *staleRouter) Partitions(context.Context) ([]PartitionInfo, error) { return infos(1, 2), nil }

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
func (failingRouter) Serve(context.Context, uint32) (uint64, error)       { return 1, nil }
func (failingRouter) Invalidate()                                         {}
func (failingRouter) Partitions(context.Context) ([]PartitionInfo, error) { return infos(1), nil }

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

// A close on an idle partition moves L with nothing to say but the new
// closed timestamp: the stream sends that bare, and does not spin on a
// Wait that wakes on L.
func TestSubscribeDeltasRidesOverACloseWithABareClosedTS(t *testing.T) {
	hub := deltas.NewHub(16 * deltas.EntryBytes)
	waits := &atomic.Int64{}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, waits: waits} })
	cl := startService(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan *rpc.GraphDelta, 64)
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
	var last uint64
	for len(got) > 0 {
		d := <-got
		if d.GetPartitionId() != 1 || d.GetResync() || len(d.GetInserted())+len(d.GetDeleted())+len(d.GetFeatures()) != 0 ||
			d.GetClosedTs() <= last {
			t.Fatalf("a close was sent as %v after closed_ts %d", d, last)
		}
		last = d.GetClosedTs()
	}
	if last != 105 {
		t.Fatalf("closed_ts reached %d, want 105", last)
	}
	// One Wait to start and one per close; a spin would be thousands.
	if n := waits.Load(); n > 20 {
		t.Fatalf("%d Waits over 5 closes: the stream spins on L", n)
	}
	// What lands after the closes is delivered.
	hub.Apply(deltas.Batch{PID: 1, TS: 106, NewestTS: 106, Ops: []kv.Op{{Key: kv.AdjOutKey(1, 1, 3, 2, 0)}}})
	select {
	case d := <-got:
		if d.GetTs() != 106 || d.GetResync() || d.GetClosedTs() != 106 {
			t.Fatalf("after the closes: %v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an edge after the closes was not delivered")
	}
}

func TestAnIdlePartitionAdvancesClosedTs(t *testing.T) {
	hub := deltas.NewHub(16 * deltas.EntryBytes)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for ts := uint64(101); ctx.Err() == nil && ts < 140; ts++ {
			hub.Apply(deltas.Batch{PID: 1, TS: ts, NewestTS: ts})
			time.Sleep(50 * time.Millisecond)
		}
	}()
	var last uint64
	for range 3 {
		d, err := stream.Recv()
		if err != nil || d.GetClosedTs() <= last {
			t.Fatalf("closed_ts %d after %d: %v, %v", d.GetClosedTs(), last, d, err)
		}
		last = d.GetClosedTs()
	}
}

func fp32Row(vid uint64) []byte {
	b := make([]byte, 16)
	for i := range 4 {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(float32(vid)+float32(i)/10))
	}
	return b
}

func featEntry(ts, vid uint64, prop uint16) deltas.Entry {
	return deltas.Entry{TS: ts, Kind: deltas.KindFeature, VID: vid, Prop: prop, Dims: 4, Row: fp32Row(vid)}
}

func TestFeatureWritesArriveWithTheirRows(t *testing.T) {
	hub := deltas.NewHub(0)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, FeatureGroups: []string{"emb"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	// Written out of vid order, one overwritten, one deleted, and a row of
	// a property that is no requested group.
	hub.Ring(1).Append([]deltas.Entry{
		featEntry(101, 9, embProp), featEntry(102, 3, embProp), featEntry(103, 5, embProp),
		featEntry(104, 7, embProp), {TS: 105, Kind: deltas.KindFeature, VID: 7, Prop: embProp, Del: true},
		featEntry(106, 3, embProp), featEntry(106, 4, embProp+1),
	})
	d, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if len(d.GetFeatures()) != 1 {
		t.Fatalf("delta = %v, want one FeatureDelta", d)
	}
	f := d.GetFeatures()[0]
	vids, _ := DecodeVIDs(f.GetVids())
	dels, _ := DecodeVIDs(f.GetDeleted())
	if f.GetGroup() != "emb" || f.GetDims() != 4 || f.GetDtype() != rpc.DType_FP32 ||
		!slices.Equal(vids, []uint64{3, 5, 9}) || !slices.Equal(dels, []uint64{7}) || d.GetClosedTs() != 106 {
		t.Fatalf("feature delta = %v (vids %v deleted %v)", d, vids, dels)
	}
	var want []byte
	for _, v := range vids {
		want = append(want, fp32Row(v)...)
	}
	if !bytes.Equal(f.GetRows(), want) {
		t.Fatalf("rows are not in vid order: % x", f.GetRows())
	}
}

func TestFeatureChangesAreFilteredByGroup(t *testing.T) {
	hub := deltas.NewHub(0)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{featEntry(101, 1, embProp),
		{TS: 101, Kind: deltas.KindFeature, VID: 2, Prop: embProp, Del: true}, {TS: 101, Src: 1, Dst: 2}})
	d, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if ins, _ := DecodeEdges(d.GetInserted()); len(d.GetFeatures()) != 0 || len(ins) != 1 {
		t.Fatalf("a subscription with no feature_groups got %v", d)
	}
}

// rangedLocal is a fakeLocal whose partition owns r.
type rangedLocal struct {
	fakeLocal
	r kv.VIDRange
}

func (l rangedLocal) Range(uint32) (kv.VIDRange, bool) { return l.r, true }

func TestAResyncNamesTheRange(t *testing.T) {
	hub := deltas.NewHub(0)
	hub.Reset(1, 50)
	svc := newService(rangedLocal{fakeLocal{fakeSampler{deg: map[uint64]int{}}}, kv.VIDRange{Lo: 10, Hi: 20}}, oneRouter{},
		Options{Self: 1}, func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 10, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := stream.Recv()
	if err != nil || !d.GetResync() || d.GetRange() == nil {
		t.Fatalf("resync = %v, %v; want it to carry the range", d, err)
	}
	if r := d.GetRange(); r.GetLo() != 10 || r.GetHi() != 20 {
		t.Fatalf("range = %v, want [10, 20)", r)
	}
}

func TestATopologyEventIsItsOwnDelta(t *testing.T) {
	hub := deltas.NewHub(0)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{{TS: 101, Src: 1, Dst: 2},
		{TS: 102, Kind: deltas.KindTopology, Topo: deltas.TopologySplit, Other: 2, At: 1000}, {TS: 103, Src: 3, Dst: 4}})
	var tops, edges int
	for tops+edges < 3 {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if tp := d.GetTopology(); tp != nil {
			if tp.GetKind() != rpc.TopologyEvent_SPLIT || tp.GetOther() != 2 || tp.GetAt() != 1000 || d.GetTs() != 102 ||
				len(d.GetInserted()) != 0 {
				t.Fatalf("topology delta = %v", d)
			}
			tops++
		}
		ins, _ := DecodeEdges(d.GetInserted())
		edges += len(ins)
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
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 10, PartitionIds: []uint32{1}, Local: true})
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

// The group's property is created after the subscribe, and the catalog
// handle was opened before: the name is in the store, not yet in the handle.
// The first feature write proves it, and the stream picks the group up.
func TestAGroupCreatedAfterTheSubscribeStreams(t *testing.T) {
	var logs strings.Builder
	var logMu sync.Mutex
	log.SetOutput(writerFunc(func(p []byte) (int, error) { logMu.Lock(); defer logMu.Unlock(); return logs.Write(p) }))
	defer log.SetOutput(os.Stderr)
	hub := deltas.NewHub(0)
	props := &propSet{known: map[string]uint16{}, pending: map[string]uint16{"emb": embProp}}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, props: props} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1},
		FeatureGroups: []string{"emb", "never"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	// Two idle closes: the unknown groups are reported once, not per pass.
	hub.Apply(deltas.Batch{PID: 1, TS: 101, NewestTS: 101})
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	hub.Apply(deltas.Batch{PID: 1, TS: 102, NewestTS: 102})
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{featEntry(103, 4, embProp)})
	for {
		d, err := stream.Recv()
		if err != nil {
			t.Fatalf("the group created after the subscribe never streamed: %v", err)
		}
		if len(d.GetFeatures()) == 1 && d.GetFeatures()[0].GetGroup() == "emb" {
			break
		}
	}
	logMu.Lock()
	defer logMu.Unlock()
	if n := strings.Count(logs.String(), `feature group "never" unknown on partition 1`); n != 1 {
		t.Fatalf("the unknown group was logged %d times, want once:\n%s", n, logs.String())
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// One timestamp's entries are never split in the ring, but the wire has a
// bound: a timestamp with more than 4 MiB of rows goes out in several
// messages. Every one but the last holds closed_ts below the timestamp.
func TestAHugeTimestampIsChunkedOnTheWire(t *testing.T) {
	hub := deltas.NewHub(64 << 20)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, FeatureGroups: []string{"emb"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	const rowBytes, n = 4096, 3000 // ~12 MiB of rows at one timestamp
	es := make([]deltas.Entry, n)
	for i := range es {
		es[i] = deltas.Entry{TS: 101, Kind: deltas.KindFeature, VID: uint64(i), Prop: embProp, Dims: rowBytes / 4, Row: make([]byte, rowBytes)}
	}
	hub.Ring(1).Append(es)
	var msgs, rows int
	var lastClosed uint64
	for rows < n {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if d.GetClosedTs() < lastClosed {
			t.Fatalf("closed_ts went back: %d after %d", d.GetClosedTs(), lastClosed)
		}
		lastClosed = d.GetClosedTs()
		size := 0
		for _, f := range d.GetFeatures() {
			size += len(f.GetRows()) + len(f.GetVids())
			rows += len(f.GetVids()) / 8
		}
		if size > deltaBatchBytes {
			t.Fatalf("a message carries %d bytes, over the wire bound", size)
		}
		if rows < n && d.GetClosedTs() >= 101 {
			t.Fatalf("closed_ts %d reached the timestamp before its last chunk", d.GetClosedTs())
		}
		msgs++
	}
	if msgs < 3 || lastClosed != 101 {
		t.Fatalf("%d messages, final closed_ts %d; want >= 3 and 101", msgs, lastClosed)
	}
}

// Within one message the newest op on an edge wins, as for a feature row:
// delete then re-insert is an insert, insert then delete is a delete.
func TestEdgesAreLastOpWinsWithinAMessage(t *testing.T) {
	hub := deltas.NewHub(0)
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{
		{TS: 101, Src: 1, Dst: 2, EType: 3, Del: true}, {TS: 102, Src: 1, Dst: 2, EType: 3},
		{TS: 103, Src: 5, Dst: 6, EType: 3}, {TS: 104, Src: 5, Dst: 6, EType: 3, Del: true},
	})
	d, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ins, _ := DecodeEdges(d.GetInserted())
	del, _ := DecodeEdges(d.GetDeleted())
	if len(ins) != 1 || ins[0].Src != 1 || len(del) != 1 || del[0].Src != 5 {
		t.Fatalf("inserted %v deleted %v, want insert 1->2 and delete 5->6 only", ins, del)
	}
}

// A property that is written but never named, beside a group nobody
// creates, must not reload the catalog on every batch: once per property id
// per interval. A different unnameable id is news and refreshes at once.
func TestUnnameablePropsRefreshTheCatalogOncePerInterval(t *testing.T) {
	hub := deltas.NewHub(0)
	props := &propSet{known: map[string]uint16{}}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, props: props} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1}, FeatureGroups: []string{"never"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	refreshes := func() int { props.mu.Lock(); defer props.mu.Unlock(); return props.refreshes }
	for ts, prop := range []uint16{77, 77, 77, 78} {
		hub.Ring(1).Append([]deltas.Entry{featEntry(uint64(101+ts), 1, prop)})
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
		if want := map[int]int{0: 1, 1: 1, 2: 1, 3: 2}[ts]; refreshes() != want {
			t.Fatalf("after batch %d: %d refreshes, want %d", ts, refreshes(), want)
		}
	}
}

// infos lists pids as the directory would, each with an unbounded range.
func infos(pids ...uint32) []PartitionInfo {
	out := make([]PartitionInfo, len(pids))
	for i, p := range pids {
		out[i] = PartitionInfo{ID: p, Range: kv.VIDRange{Hi: ^uint64(0)}}
	}
	return out
}

// The group is subscribed before it exists, and its first row arrives while
// a lookup by name still says "unknown" (PD answered absent a moment ago).
// The row's property id has a name, and it is the requested group's: the
// stream must deliver the row, not filter it and move its cursor past.
func TestAGroupNamedOnlyByItsRowsIDStreams(t *testing.T) {
	hub := deltas.NewHub(0)
	props := &propSet{known: map[string]uint16{}, byID: map[uint16]string{embProp: "emb"}}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, props: props} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1},
		FeatureGroups: []string{"emb"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Apply(deltas.Batch{PID: 1, TS: 101, NewestTS: 101})
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{featEntry(102, 4, embProp)})
	for {
		d, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if len(d.GetFeatures()) == 1 && d.GetFeatures()[0].GetGroup() == "emb" {
			return
		}
		if d.GetClosedTs() >= 102 {
			t.Fatalf("the row at 102 was consumed without being delivered: %v", d)
		}
	}
}

// A catalog that cannot reach its registry fails the stream (UNAVAILABLE,
// so the subscriber retries) rather than reading the row as unnameable and
// dropping it.
func TestAPropNameErrorFailsTheStream(t *testing.T) {
	hub := deltas.NewHub(0)
	props := &propSet{known: map[string]uint16{}, nameErr: errors.New("registry unreachable")}
	svc := newService(fakeLocal{fakeSampler{deg: map[uint64]int{}}}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub, props: props} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{1},
		FeatureGroups: []string{"emb"}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{featEntry(101, 4, embProp)})
	for {
		d, err := stream.Recv()
		if err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("stream failed with %v, want UNAVAILABLE", err)
			}
			return
		}
		if d.GetClosedTs() >= 101 {
			t.Fatalf("the row at 101 was consumed although its name could not be read: %v", d)
		}
	}
}

// movingLocal hosts partition 1 until gone is set.
type movingLocal struct {
	fakeLocal
	gone *atomic.Bool
}

func (m movingLocal) Hosts(pid uint32) bool { return pid == 1 && !m.gone.Load() }
func (m movingLocal) Hosted() []uint32 {
	if m.gone.Load() {
		return nil
	}
	return []uint32{1}
}

// A partition that leaves the node mid-stream has its ring dropped. The
// stream must end without bringing an empty ring back for good.
func TestAStreamDoesNotRecreateADroppedRing(t *testing.T) {
	hub := deltas.NewHub(4 * deltas.EntryBytes)
	gone := &atomic.Bool{}
	svc := newService(movingLocal{fakeLocal{fakeSampler{deg: map[uint64]int{}}}, gone}, oneRouter{}, Options{Self: 1},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{PartitionIds: []uint32{1}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(1).Append([]deltas.Entry{{TS: 101, Src: 1, Dst: 2}})
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	gone.Store(true)
	hub.Drop(1)
	for {
		_, err := stream.Recv()
		if err == nil {
			continue
		}
		if status.Code(err) != codes.NotFound {
			t.Fatalf("stream ended with %v, want NOT_FOUND", err)
		}
		break
	}
	if slices.Contains(hub.Partitions(), 1) {
		t.Fatal("the stream recreated the dropped ring")
	}
}

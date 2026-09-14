package sampling

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/rpc"
)

// fakeLocal serves partition 1 from fakeSampler at snapshot ts 100.
type fakeLocal struct{ s fakeSampler }

func (f fakeLocal) Hosts(pid uint32) bool { return pid == 1 }
func (f fakeLocal) Open(_ context.Context, pid uint32, _ []uint16) (LocalSampler, uint64, error) {
	if pid != 1 {
		return nil, 0, errors.New("not hosted")
	}
	return f.s, 100, nil
}

type oneRouter struct{}

func (oneRouter) Route(context.Context, uint64) (uint32, error) { return 1, nil }
func (oneRouter) Serve(context.Context, uint32) (uint64, error)  { return 1, nil }
func (oneRouter) Invalidate()                                     {}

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
	svc := NewService(fakeLocal{fakeSampler{deg: deg}}, oneRouter{}, Options{Self: 1})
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
	svc := NewService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, Options{Self: 1})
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
	svc := NewService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, Options{Self: 1, MaxDraws: 10})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{
		Seeds: []uint64{1, 2, 3}, Fanout: []uint32{5},
	})
	if _, err := stream.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("got %v, want RESOURCE_EXHAUSTED", err)
	}
}

func TestUnboundServiceIsUnavailable(t *testing.T) {
	svc := NewService(nil, nil, Options{Self: 1})
	cl := startService(t, svc)
	stream, _ := cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v, want UNAVAILABLE before Bind", err)
	}
	svc.Bind(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1}}}, oneRouter{}, nil)
	stream, _ = cl.SampleNeighbors(context.Background(), &rpc.SampleRequest{Seeds: []uint64{1}, Fanout: []uint32{1}})
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("after Bind: %v", err)
	}
}

// A hop over a partition this node does not hold, with no fan-out.
type twoRouter struct{}

func (twoRouter) Route(_ context.Context, vid uint64) (uint32, error) { return uint32(1 + vid%2), nil }
func (twoRouter) Serve(context.Context, uint32) (uint64, error)        { return 2, nil }
func (twoRouter) Invalidate()                                           {}

func TestRemotePartitionWithoutFanOutIsUnavailable(t *testing.T) {
	svc := NewService(fakeLocal{fakeSampler{deg: map[uint64]int{1: 1, 2: 1}}}, twoRouter{}, Options{Self: 1})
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

func (l localFor) Hosts(pid uint32) bool { return pid == l.pid }
func (l localFor) Open(_ context.Context, pid uint32, _ []uint16) (LocalSampler, uint64, error) {
	if pid != l.pid {
		return nil, 0, errors.New("not hosted")
	}
	return l.s, l.ts, nil
}

func TestHopsFanOutToThePeerHoldingThePartition(t *testing.T) {
	deg := map[uint64]int{1: 2, 2: 2}
	remote := NewService(localFor{pid: 2, s: fakeSampler{deg: deg}, ts: 7}, twoRouter{}, Options{Self: 2})
	remoteCl := startService(t, remote)
	svc := NewService(localFor{pid: 1, s: fakeSampler{deg: deg}, ts: 9}, twoRouter{}, Options{Self: 1,
		Peer: func(node uint64) (rpc.SamplingClient, error) {
			if node != 2 {
				return nil, errors.New("unknown node")
			}
			return remoteCl, nil
		}})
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

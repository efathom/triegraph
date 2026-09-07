package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"triegraph/internal/analytics"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

const bufSize = 1 << 20

// The same algorithm over the same graph must give identical results whether
// messages went through channels or gRPC. Without this the two exchanges
// drift and only one of them is ever really tested.
//
// Values alone is not enough: Result.Messages is the milestone's headline
// measured output, and Supersteps is how many rounds it took to get there.
// A version of this test that only compared Values would pass unchanged if
// the gRPC path sent twice as many messages, or took twice as many
// supersteps, to reach the same answer -- so all three are compared here.
func TestInProcAndGRPCExchangesAgree(t *testing.T) {
	graph := func() []pie.FragmentView { return twoPartitionChain() }

	inproc := runInProc(t, graph())
	overGRPC := runOverGRPC(t, graph())

	if len(inproc.Values) != len(overGRPC.Values) {
		t.Fatalf("in-process produced %d values, gRPC %d", len(inproc.Values), len(overGRPC.Values))
	}
	for v, want := range inproc.Values {
		if got := overGRPC.Values[v]; got != want {
			t.Errorf("vertex %d: in-process %d, gRPC %d", v, want, got)
		}
	}
	if inproc.Messages != overGRPC.Messages {
		t.Errorf("Messages diverged: in-process %d, gRPC %d", inproc.Messages, overGRPC.Messages)
	}
	if inproc.Supersteps != overGRPC.Supersteps {
		t.Errorf("Supersteps diverged: in-process %d, gRPC %d", inproc.Supersteps, overGRPC.Supersteps)
	}
}

// REGRESSION (ruling R12): PieServer dedups a batch on (run_id, superstep,
// src_partition). If Send grouped outgoing messages by destination
// PARTITION, one source partition whose messages fan out to two destination
// partitions hosted on the SAME node would issue two Deliver calls carrying
// that identical triple to that node — the second indistinguishable from a
// retry of the first, and dropped. That is message loss wearing the costume
// of correct dedup: the fix is to group by destination NODE instead, so the
// triple really is unique per receiver.
func TestGRPCExchangeGroupsByNodeNotByPartition(t *testing.T) {
	// Partitions 2 and 3 both live on node 100; partition 1 (the sender)
	// sends one message to each in the same superstep.
	place := pie.StaticPlacement{2: 100, 3: 100}

	node100 := NewPieServer("run-1")
	client := startBufconnPieServer(t, node100)

	dial := func(pie.NodeID) (rpc.PieClient, error) { return client, nil }
	ex := NewGRPCExchange[uint64]("run-1", 1, place, dial, NewPieServer("run-1"), pie.Uint64Codec{})

	err := ex.Send(context.Background(), 0, []pie.Msg[uint64]{
		{Dst: 2, Vertex: 9, Value: 1},
		{Dst: 3, Vertex: 20, Value: 2},
	})
	if err != nil {
		t.Fatal(err)
	}

	got2 := node100.Inbox(pie.PartitionID(2), 0)
	got3 := node100.Inbox(pie.PartitionID(3), 0)
	if len(got2) != 1 {
		t.Errorf("partition 2's inbox holds %d messages, want 1: %+v", len(got2), got2)
	}
	if len(got3) != 1 {
		t.Errorf("partition 3's inbox holds %d messages, want 1 (got %+v) -- if this "+
			"is 0, the second Deliver call for this node was dropped as a duplicate "+
			"of the first, because Send grouped by partition instead of by node",
			len(got3), got3)
	}
}

func runInProc(t *testing.T, frags []pie.FragmentView) pie.Result[uint64] {
	t.Helper()
	x := pie.NewInProc[uint64]([]pie.PartitionID{1, 2})
	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}]([]pie.PartitionID{1, 2})).
		Run(context.Background(), pie.MaxID{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func runOverGRPC(t *testing.T, frags []pie.FragmentView) pie.Result[uint64] {
	t.Helper()
	const runID = "run-grpc-equivalence"

	srv1 := NewPieServer(runID)
	srv2 := NewPieServer(runID)
	client1 := startBufconnPieServer(t, srv1)
	client2 := startBufconnPieServer(t, srv2)

	// Partition 1 lives on node 1, partition 2 on node 2 -- two separate
	// servers, exactly as two separate processes would be.
	place := pie.StaticPlacement{1: 1, 2: 2}
	dial := func(n pie.NodeID) (rpc.PieClient, error) {
		switch n {
		case 1:
			return client1, nil
		case 2:
			return client2, nil
		default:
			return nil, fmt.Errorf("no client for node %d", n)
		}
	}

	// Runtime.Run calls ex(pid) repeatedly within a superstep to check
	// Sent/Received for the barrier; each call must return the SAME
	// Exchange instance for a partition, since Sent's count lives on the
	// GRPCExchange itself. Building both once and switching on pid (rather
	// than constructing fresh each call) is what makes that hold.
	ex1 := NewGRPCExchange[uint64](runID, 1, place, dial, srv1, pie.Uint64Codec{})
	ex2 := NewGRPCExchange[uint64](runID, 2, place, dial, srv2, pie.Uint64Codec{})
	ex := func(pid pie.PartitionID) pie.Exchange[uint64] {
		switch pid {
		case 1:
			return ex1
		case 2:
			return ex2
		default:
			t.Fatalf("no exchange for partition %d", pid)
			return nil
		}
	}

	res, err := pie.NewRuntime[uint64, struct{}](pie.Options{MaxSupersteps: 50},
		pie.NewInProcBarrier[struct{}]([]pie.PartitionID{1, 2})).
		Run(context.Background(), pie.MaxID{}, frags, ex, func(uint64) {})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// startBufconnPieServer serves srv over an in-memory bufconn listener and
// returns a client dialed against it, cleaned up when the test ends.
func startBufconnPieServer(t *testing.T, srv *PieServer) rpc.PieClient {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	gs := grpc.NewServer(rpc.ServerOptions()...)
	rpc.RegisterPieServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	dialer := func(context.Context, string) (net.Conn, error) { return lis.Dial() }
	conn, err := grpc.NewClient("passthrough:///bufnet",
		append(rpc.DialOptions(),
			grpc.WithContextDialer(dialer),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return rpc.NewPieClient(conn)
}

// twoPartitionChain is duplicated from internal/pie's runtime_test.go fixture
// rather than exported from it: memFragment is unexported test code in
// package pie, unreachable from package server, and a production package
// should not export a test double just to satisfy another package's test. A
// six-line fixture appearing twice is the lesser evil.
//
// Two partitions joined by one boundary edge: 1 -> 2 -> 3, split 1|{2,3}.
// Every vertex must end at 3, which requires messages to cross both ways.
func twoPartitionChain() []pie.FragmentView {
	return []pie.FragmentView{
		&memFragment{
			pid:     1,
			graph:   analytics.NewMapGraph(map[uint64][]uint64{1: {2}}),
			owns:    map[uint64]bool{1: true},
			ownerOf: map[uint64]pie.PartitionID{2: 2, 3: 2},
		},
		&memFragment{
			pid:     2,
			graph:   analytics.NewMapGraph(map[uint64][]uint64{2: {3}, 3: {1}}),
			owns:    map[uint64]bool{2: true, 3: true},
			ownerOf: map[uint64]pie.PartitionID{1: 1},
		},
	}
}

// memFragment is an in-memory pie.FragmentView for tests, duplicated from
// internal/pie/maxid_test.go (see twoPartitionChain above for why).
type memFragment struct {
	pid     pie.PartitionID
	graph   analytics.MapGraph
	owns    map[uint64]bool
	ownerOf map[uint64]pie.PartitionID
	// err is sticky first-error-wins, mirroring prod storeFragment: an
	// OwnerOf miss is a dropped boundary edge that would otherwise converge
	// to a partition-local answer looking like a clean fixpoint.
	err error
}

func (f *memFragment) Partition() pie.PartitionID { return f.pid }
func (f *memFragment) Owns(v uint64) bool         { return f.owns[v] }
func (f *memFragment) OwnerOf(v uint64) (pie.PartitionID, bool) {
	p, ok := f.ownerOf[v]
	if !ok {
		if f.err == nil {
			f.err = fmt.Errorf("test: cannot resolve owner of %d", v)
		}
		return 0, false
	}
	return p, ok
}
func (f *memFragment) Vertices(yield func(v uint64) bool) {
	for v := range f.owns {
		if !yield(v) {
			return
		}
	}
}
func (f *memFragment) Graph() analytics.GraphView { return f.graph }

// Err returns the sticky OwnerOf miss, mirroring storeFragment.Err. The
// twoPartitionChain fixture is complete by construction, so this stays nil
// there; a miss would mean a dropped boundary edge.
func (f *memFragment) Err() error { return f.err }

// REGRESSION: storeFragment.err must be race-safe. Parallel OwnerOf failures
// plus concurrent Err reads used to race (no lock); run with -race to pin
// the mutex. First-error-wins must still hold: Err wraps the first vertex.
func TestStoreFragmentErrIsSafeUnderConcurrentOwnerOfFailures(t *testing.T) {
	f := &storeFragment{pid: 1, own: stubResolver{err: errors.New("directory unavailable")}}
	const n = 50
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(v uint64) {
			defer wg.Done()
			if _, ok := f.OwnerOf(v); ok {
				t.Error("OwnerOf reported an owner despite the resolver failing")
			}
			_ = f.Err()
		}(uint64(i))
	}
	wg.Wait()
	if f.Err() == nil {
		t.Fatal("concurrent resolver failures were swallowed; Err() is nil")
	}
}

// REGRESSION: a 0-message Deliver must not consume the (superstep, src)
// triple. Marking it seen makes a later NON-empty batch for the same triple
// read as a retry (Accepted=false) and drops real messages with no error.
// Empty batches change no state, so they stay idempotent and unmarked.
func TestPieServerEmptyBatchDoesNotPoisonDedup(t *testing.T) {
	s := NewPieServer("run-1")
	empty := &rpc.DeliverRequest{RunId: "run-1", Superstep: 0, SrcPartition: 1}
	resp, err := s.Deliver(context.Background(), empty)
	if err != nil {
		t.Fatal(err)
	}
	if !resp.GetAccepted() {
		t.Fatal("empty batch was rejected; empty batches are idempotent no-ops")
	}
	payload := pie.Uint64Codec{}.Encode(7)
	real, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: payload}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !real.GetAccepted() {
		t.Fatal("non-empty batch after an empty batch for the same triple was rejected as a duplicate; the empty batch poisoned dedup")
	}
	if got := len(s.Inbox(pie.PartitionID(2), 0)); got != 1 {
		t.Fatalf("inbox holds %d messages, want 1", got)
	}
}

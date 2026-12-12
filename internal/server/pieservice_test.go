package server

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"triegraph/internal/cluster"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// A node registers extra services through Config.RegisterServices, and they
// must be on the server BEFORE it starts serving: grpc-go panics on a
// RegisterService that follows Serve, so a hook that fired afterwards would
// not be a slow registration, it would be a missing service.
func TestClusterNodeRegistersExtraServices(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()

	registered := false
	n, err := cluster.Open(cluster.Config{
		NodeID: 1, Addr: addr, Listener: lis,
		Peers:      map[uint64]string{1: addr},
		Partitions: map[uint32]cluster.Partition{1: {Voters: []uint64{1}}},
		RaftDir:    t.TempDir(), DataDir: t.TempDir(),
		// As written; one partition defaults to managed.
		ManagedStore: cluster.StoreMode(false),
		RegisterServices: []func(*grpc.Server, *cluster.Node){
			func(gs *grpc.Server, n *cluster.Node) {
				registered = true
				rpc.RegisterPieServer(gs, NewPieService(n, NewRuns(RunsOptions{})))
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if !registered {
		t.Fatal("the RegisterServices hook never ran")
	}

	conn, err := grpc.NewClient(addr, append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// A registered-but-unconfigured service answers with its own refusal.
	// Unimplemented would mean it was never registered at all.
	_, err = rpc.NewPieClient(conn).EndRun(ctx, &rpc.EndRunRequest{RunId: "nope"})
	if status.Code(err) == codes.Unimplemented {
		t.Fatal("the Pie service is not on the node's server; the hook ran too late to register it")
	}
}

// A run this node is not holding must be REFUSED. Accepting a delivery into a
// freshly made run would report success for a message nobody will ever read,
// which is the one thing a delivery must never do.
func TestPieServiceRefusesAnUnknownRun(t *testing.T) {
	svc := NewPieService(nil, NewRuns(RunsOptions{}))
	_, err := svc.Deliver(context.Background(), &rpc.DeliverRequest{RunId: "ghost"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v (code %s), want FailedPrecondition", err, status.Code(err))
	}
}

// The topology travels with the run so every fragment resolves against ONE
// snapshot. A run without one cannot resolve a boundary vertex at all.
func TestRunTopologyResolvesOwnershipAndPlacement(t *testing.T) {
	topo, err := newRunTopology([]*rpc.PartitionTopology{
		{Partition: 2, Node: 20, RangeLo: 100, RangeHi: 200},
		{Partition: 1, Node: 10, RangeLo: 0, RangeHi: 100},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := topo.partitions(); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("partitions = %v, want [1 2] ascending", got)
	}
	for _, c := range []struct {
		vid  uint64
		want pie.PartitionID
	}{{0, 1}, {99, 1}, {100, 2}, {199, 2}} {
		got, err := topo.OwnerOf(c.vid)
		if err != nil {
			t.Fatalf("OwnerOf(%d): %v", c.vid, err)
		}
		if got != c.want {
			t.Errorf("OwnerOf(%d) = %d, want %d", c.vid, got, c.want)
		}
	}
	// A vertex no partition owns is an error, never a plausible partition: a
	// guess ships a boundary message to a fragment that drops it on its Owns
	// check, with nothing reported anywhere.
	if _, err := topo.OwnerOf(500); err == nil {
		t.Error("OwnerOf resolved a vertex outside every partition's range")
	}
	if n, err := topo.NodeFor(2); err != nil || n != 20 {
		t.Errorf("NodeFor(2) = %d, %v; want 20", n, err)
	}
	if _, err := topo.NodeFor(9); !errors.Is(err, pie.ErrNoPlacement) {
		t.Errorf("NodeFor(9) = %v, want pie.ErrNoPlacement", err)
	}
}

// An empty range owns nothing, so a vertex routed to it resolves to a
// partition that cannot hold it. Refusing at startup is the difference
// between an error and a boundary edge silently dropped every superstep.
func TestRunTopologyRefusesAnEmptyRange(t *testing.T) {
	_, err := newRunTopology([]*rpc.PartitionTopology{
		{Partition: 1, Node: 10, RangeLo: 50, RangeHi: 50},
	})
	if err == nil {
		t.Fatal("an empty vertex range was accepted")
	}
	if !strings.Contains(err.Error(), "partition 1") {
		t.Errorf("err = %v, want the offending partition named", err)
	}
	if _, err := newRunTopology(nil); err == nil {
		t.Error("a run with no topology at all was accepted")
	}
}

var _ = bufconn.Listen

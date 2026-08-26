package pd

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

func clientFor(t *testing.T, n *Node) *Client {
	t.Helper()
	c, err := NewClient(n.cfg.Peers, ClientOptions{LeaseSize: 128, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// Timestamps come out increasing, and the client is not RPCing for each one.
func TestClientTimestampsAreMonotonicAndBatched(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var prev uint64
	for i := 0; i < 1_000; i++ {
		ts, err := c.Timestamp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("timestamp %d did not exceed %d", ts, prev)
		}
		prev = ts
	}
	// 1000 timestamps from 128-wide leases is 8 RPCs, not 1000.
	if got := c.leaseRPCs(); got > 20 {
		t.Errorf("%d TSO RPCs for 1000 timestamps; the lease cache is not working", got)
	}
}

func TestClientFindsTheLeader(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.knownLeader() == 0 {
		t.Error("the client did not record which node answered")
	}
}

func TestDirectoryIsCachedAndRefreshable(t *testing.T) {
	n := singlePD(t)
	c := clientFor(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := c.Bootstrap(ctx, bootstrapReq()); err != nil {
		t.Fatal(err)
	}
	d1, err := c.Directory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before := c.directoryRPCs()
	if _, err := c.Directory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() != before {
		t.Error("a second Directory() call went to the network; it must serve from cache")
	}
	if _, err := c.RefreshDirectory(ctx); err != nil {
		t.Fatal(err)
	}
	if c.directoryRPCs() == before {
		t.Error("RefreshDirectory did not go to the network")
	}
	if len(d1.Partitions) == 0 {
		t.Error("the cached directory is empty")
	}
}

// A dead PD must produce an error, not a hang.
func TestClientFailsWhenNoPDAnswers(t *testing.T) {
	c, err := NewClient(map[uint64]string{1: "127.0.0.1:1"}, ClientOptions{Timeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.Directory(ctx); err == nil {
		t.Error("an unreachable PD returned success")
	}
}

func bootstrapReq() *rpc.BootstrapRequest {
	return &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}
}

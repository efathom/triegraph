package pd

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/rpc"
)

func TestBootstrapIsIdempotent(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}
	first, err := srv.Bootstrap(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetAlready() {
		t.Error("the first bootstrap reported the cluster was already bootstrapped")
	}
	second, err := srv.Bootstrap(ctx, req)
	if err != nil {
		t.Fatalf("a retried bootstrap failed: %v — a supervisor restart must not be an error", err)
	}
	if !second.GetAlready() {
		t.Error("the second bootstrap did not report `already`")
	}
	if len(second.GetPartitions()) != 1 {
		t.Errorf("the retry returned %d partitions, want the existing 1", len(second.GetPartitions()))
	}
}

// A follower must refuse AND say who to ask.
func TestNonLeaderRedirects(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	n.stepDownForTest()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := srv.Tso(ctx, &rpc.TsoRequest{Count: 1})
	if err == nil {
		t.Fatal("a non-leader served a timestamp")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("code = %s, want FailedPrecondition", status.Code(err))
	}
	if !strings.Contains(err.Error(), "leader") {
		t.Errorf("the error does not name a leader: %v", err)
	}
}

func TestTsoRejectsAnAbsurdCount(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := srv.Tso(ctx, &rpc.TsoRequest{Count: 0}); err == nil {
		t.Error("a zero-count lease was accepted")
	}
	if _, err := srv.Tso(ctx, &rpc.TsoRequest{Count: MaxLogical + 2}); err == nil {
		t.Error("a lease larger than one millisecond was accepted")
	}
}

func TestGetDirectoryReturnsWhatWasBootstrapped(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}}},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := srv.GetDirectory(ctx, &rpc.GetDirectoryRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetStores()) != 2 || len(got.GetPartitions()) != 1 {
		t.Errorf("directory = %d stores, %d partitions", len(got.GetStores()), len(got.GetPartitions()))
	}
	if got.GetPartitions()[0].GetConfVer() == 0 {
		t.Error("the bootstrapped partition has no epoch")
	}
}

func pdTestCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 10*time.Second)
}

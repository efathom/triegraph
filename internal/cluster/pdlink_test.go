package cluster

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// An operator computed against a superseded membership must be refused.
func TestApplyOperatorRejectsAStaleEpoch(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	voters, err := n.Voters(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(voters) != 1 {
		t.Fatalf("voters = %v, want one", voters)
	}
	err = n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_REPLICA, PartitionId: 1, Target: 2, ConfVer: 9999,
	})
	if !errors.Is(err, ErrStaleOperator) {
		t.Errorf("ApplyOperator with a mismatched epoch = %v, want ErrStaleOperator", err)
	}
}

func TestApplyOperatorRejectsAnUnhostedPartition(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_REPLICA, PartitionId: 99, Target: 2,
	}); err == nil {
		t.Error("an operator for an unhosted partition was accepted")
	}
}

// NOOP is a legal operator: PD sends it when it has nothing for a store.
func TestApplyOperatorNoop(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.ApplyOperator(ctx, &rpc.Operator{Kind: rpc.Operator_NOOP, PartitionId: 1}); err != nil {
		t.Errorf("NOOP returned %v", err)
	}
}

// SPLIT and MERGE are implemented now (M2-6), but an unknown kind must
// still be refused rather than silently dropped.
func TestApplyOperatorRefusesAnUnknownKind(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cv, err := n.confVer(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_Kind(99), PartitionId: 1, ConfVer: cv,
	}); err == nil {
		t.Error("an unknown operator kind was accepted")
	}
}

func TestHeartbeatReportsHostedPartitions(t *testing.T) {
	n := singleNode(t)
	req := n.heartbeatRequest()
	if req.GetStore().GetId() != 1 {
		t.Errorf("store id = %d, want 1", req.GetStore().GetId())
	}
	if len(req.GetPartitions()) != 1 || req.GetPartitions()[0].GetId() != 1 {
		t.Errorf("partitions = %v, want just partition 1", req.GetPartitions())
	}
	if req.GetStore().GetAddr() == "" {
		t.Error("the heartbeat does not carry this store's address")
	}
}

// The node's resolver answers from PD's directory: a live store at the
// address it heartbeats, and never a retired one, which keeps its entry.
// One read serves every lookup inside pdResolverTTL.
func TestThePDResolverNeverAnswersARetiredStore(t *testing.T) {
	reads := 0
	r := newPDResolver(&fakePeers{}, func(context.Context) (*pd.Directory, error) {
		reads++
		d := pd.NewDirectory()
		d.Stores[4] = &pd.Store{ID: 4, Addr: "10.0.0.4:7000"}
		d.Stores[5] = &pd.Store{ID: 5, Addr: "10.0.0.5:7000", Explicit: pd.StoreTombstone}
		return d, nil
	})
	ctx := context.Background()
	if a, ok := r.resolve(ctx, 4); !ok || a != "10.0.0.4:7000" {
		t.Errorf("resolve(4) = %q, %v; want 10.0.0.4:7000", a, ok)
	}
	if a, ok := r.resolve(ctx, 5); ok {
		t.Errorf("resolve(5), retired = %q; want no answer", a)
	}
	if _, ok := r.resolve(ctx, 6); ok {
		t.Error("resolve(6), unknown to PD, answered")
	}
	if reads != 1 {
		t.Errorf("PD's directory was read %d times for three lookups, want 1", reads)
	}
}

// The heartbeat reports the address others should dial: AdvertiseAddr when
// set, else Addr.
func TestTheHeartbeatReportsTheAdvertisedAddress(t *testing.T) {
	c := Config{Addr: "0.0.0.0:7000"}
	if got := c.Advertise(); got != "0.0.0.0:7000" {
		t.Errorf("Advertise() with none set = %q, want Addr", got)
	}
	c.AdvertiseAddr = "node4.example:7000"
	if got := c.Advertise(); got != "node4.example:7000" {
		t.Errorf("Advertise() = %q, want AdvertiseAddr", got)
	}
	n := singleNode(t)
	if got, want := n.heartbeatRequest().GetStore().GetAddr(), n.cfg.Advertise(); got != want {
		t.Errorf("heartbeat reports %q, want %q", got, want)
	}
}

// fakePeers is the registry as the resolver sees it: the ids it resolved,
// and what it was told to forget.
type fakePeers struct {
	resolved []uint64
	forgot   []uint64
}

func (f *fakePeers) Resolved() []uint64 { return f.resolved }
func (f *fakePeers) Forget(id uint64)   { f.forgot = append(f.forgot, id) }

// A refresh of PD's directory forgets, at once, every resolved peer PD now
// says is retired or no longer knows -- and its connection with it -- rather
// than wait for that connection to fail. A live one is kept.
func TestARefreshForgetsAPeerPDRetired(t *testing.T) {
	peers := &fakePeers{resolved: []uint64{4, 5, 6}}
	r := newPDResolver(peers, func(context.Context) (*pd.Directory, error) {
		d := pd.NewDirectory()
		d.Stores[4] = &pd.Store{ID: 4, Addr: "10.0.0.4:7000"}
		d.Stores[5] = &pd.Store{ID: 5, Addr: "10.0.0.5:7000", Explicit: pd.StoreTombstone}
		return d, nil // 6 is gone
	})
	r.resolve(context.Background(), 7)
	slices.Sort(peers.forgot)
	if !slices.Equal(peers.forgot, []uint64{5, 6}) {
		t.Errorf("forgot %v, want [5 6]", peers.forgot)
	}
}

// The heartbeat loop's check forgets a resolved peer PD has since retired,
// with no lookup to prompt it: at most every peerSweepEvery, and only while
// some peer came from PD -- a node with only configured peers reads nothing.
func TestASweepForgetsAPeerPDRetiredSinceItWasResolved(t *testing.T) {
	retired := false
	reads := 0
	peers := &fakePeers{}
	r := newPDResolver(peers, func(context.Context) (*pd.Directory, error) {
		reads++
		d := pd.NewDirectory()
		d.Stores[4] = &pd.Store{ID: 4, Addr: "10.0.0.4:7000"}
		if retired {
			d.Stores[4].Explicit = pd.StoreTombstone
		}
		return d, nil
	})
	ctx, now := context.Background(), time.Now()
	r.sweep(ctx, now)
	if reads != 0 {
		t.Fatalf("a node with no PD-found peer read PD's directory %d times", reads)
	}
	peers.resolved = []uint64{4}
	r.sweep(ctx, now)
	if reads != 1 || len(peers.forgot) != 0 {
		t.Fatalf("first check: %d reads, forgot %v; want 1 read, nothing forgotten", reads, peers.forgot)
	}
	retired = true
	r.sweep(ctx, now.Add(peerSweepEvery/2))
	if reads != 1 {
		t.Errorf("checked again after %v, want at most every %v", peerSweepEvery/2, peerSweepEvery)
	}
	r.sweep(ctx, now.Add(peerSweepEvery))
	if !slices.Equal(peers.forgot, []uint64{4}) {
		t.Errorf("after PD retired 4, one check forgot %v, want [4]", peers.forgot)
	}
}

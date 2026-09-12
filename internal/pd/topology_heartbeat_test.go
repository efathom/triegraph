package pd

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// A heartbeat that names a leader must change the leader and nothing else.
// It used to rewrite the partition with only id, voters and leader, and
// the range came out as [0,0): every route in the cluster then failed.
func TestAHeartbeatNamingALeaderKeepsTheRange(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}, Learners: []uint64{3}}},
	}); err != nil {
		t.Fatal(err)
	}
	before := n.State().Directory().Partitions[1]
	if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
		Store: &rpc.StorePb{Id: 1, Addr: "s1"},
		Partitions: []*rpc.PartitionMetaPb{{
			Id: 1, Voters: []uint64{1, 2}, Learners: []uint64{3}, Leader: 1, ConfVer: 3,
			RangeLo: before.Range.Lo, RangeHi: before.Range.Hi,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	after := n.State().Directory().Partitions[1]
	if after.Leader != 1 {
		t.Fatalf("leader = %d, want 1", after.Leader)
	}
	if after.Range != before.Range {
		t.Errorf("the leader update changed the range: %+v -> %+v", before.Range, after.Range)
	}
	if len(after.Learners) != 1 {
		t.Errorf("the leader update dropped the learners: %v", after.Learners)
	}
	if after.ConfVer != 3 {
		t.Errorf("conf_ver = %d, want the group's reported 3", after.ConfVer)
	}
	if _, err := n.State().Directory().Route(12345); err != nil {
		t.Errorf("after a leader heartbeat nothing routes: %v", err)
	}
}

// The leader reporting a wider range than PD has is a merge that already
// happened. PD records it: the donor goes, the acceptor widens.
func TestAHeartbeatReportsAMergePDDidNotOrder(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	full := kv.FullRange()
	mid := full.Lo + (full.Hi-full.Lo)/2
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{
			{Id: 1, Voters: []uint64{1}, RangeLo: full.Lo, RangeHi: mid},
			{Id: 2, Voters: []uint64{1}, RangeLo: mid, RangeHi: full.Hi},
		},
	}); err != nil {
		t.Fatal(err)
	}
	report := func(leader uint64) {
		t.Helper()
		if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store: &rpc.StorePb{Id: 1, Addr: "s1"},
			Partitions: []*rpc.PartitionMetaPb{{
				Id: 1, Voters: []uint64{1}, Leader: leader,
				RangeLo: full.Lo, RangeHi: full.Hi, // 1 absorbed 2
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// From a store that is NOT the leader: no news. A lagging follower
	// reports the topology it has, not the topology there is.
	report(2)
	if _, ok := n.State().Directory().Partitions[2]; !ok {
		t.Fatal("a non-leader's report changed the topology")
	}
	report(1)
	d := n.State().Directory()
	if _, ok := d.Partitions[2]; ok {
		t.Error("the donor is still in the directory after its leader reported the merge")
	}
	if got := d.Partitions[1].Range; got != full {
		t.Errorf("acceptor range = %+v, want the whole keyspace", got)
	}
	if err := d.Coverage(); err != nil {
		t.Error(err)
	}
}

// A requested split is issued regardless of size, and a requested merge
// folds the partition into its neighbour; neither needs the policy on.
func TestRequestedOperatorsAreIssuedWithThePolicyOff(t *testing.T) {
	s := NewScheduler(SchedulerConfig{NoSplit: true, NoMerge: true})
	d := &Directory{
		Stores:     map[uint64]*Store{1: {ID: 1}},
		Partitions: map[uint32]PartitionMeta{1: {ID: 1, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.FullRange()}},
		NextPID:    2,
	}
	now := time.Now()
	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Fatalf("policy off, nothing requested, yet Plan issued %v", ops)
	}
	if err := s.Request(rpc.Operator_ADD_REPLICA, 1); err == nil {
		t.Error("a request for an operator kind other than split/merge was accepted")
	}
	if err := s.Request(rpc.Operator_SPLIT, 1); err != nil {
		t.Fatal(err)
	}
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_SPLIT || ops[0].GetNewPartitionId() != 2 {
		t.Fatalf("requested split: Plan issued %v", ops)
	}
	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Fatalf("the split was issued twice: %v", ops)
	}
	// The split lands: PD's directory shows both halves.
	at := ops[0].GetSplitAt()
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1}, Leader: 1, ConfVer: 2, Range: kv.VIDRange{Lo: 0, Hi: at}}
	d.Partitions[2] = PartitionMeta{ID: 2, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: at, Hi: kv.FullRange().Hi}}
	if err := s.Request(rpc.Operator_MERGE, 2); err != nil {
		t.Fatal(err)
	}
	ops = s.Plan(d, now.Add(time.Second))
	// 2 is the last partition, so it is absorbed by 1: the operator goes
	// to 1 with 2 as the donor.
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_MERGE ||
		ops[0].GetPartitionId() != 1 || ops[0].GetSource() != 2 {
		t.Fatalf("requested merge of the last partition: Plan issued %v", ops)
	}
}

// A requested split is delivered to the partition's leader in its next
// heartbeat, carrying the epoch the leader reported.
func TestARequestedSplitIsDeliveredToTheLeader(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	full := kv.FullRange()
	mid := full.Lo + (full.Hi-full.Lo)/2
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}},
		Partitions: []*rpc.PartitionMetaPb{
			{Id: 1, Voters: []uint64{1, 2}, RangeLo: full.Lo, RangeHi: mid},
			{Id: 2, Voters: []uint64{1, 2}, RangeLo: mid, RangeHi: full.Hi},
		},
	}); err != nil {
		t.Fatal(err)
	}
	heartbeat := func(store uint64) []*rpc.Operator {
		t.Helper()
		var parts []*rpc.PartitionMetaPb
		for _, pid := range []uint32{1, 2} {
			p := n.State().Directory().Partitions[pid]
			parts = append(parts, &rpc.PartitionMetaPb{
				Id: pid, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 2,
				RangeLo: p.Range.Lo, RangeHi: p.Range.Hi,
			})
		}
		resp, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store: &rpc.StorePb{Id: store, Addr: "s"}, Partitions: parts,
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetOperators()
	}
	heartbeat(1)
	heartbeat(2)
	if _, err := srv.RequestOperator(ctx, &rpc.RequestOperatorRequest{Kind: rpc.Operator_SPLIT, PartitionId: 2}); err != nil {
		t.Fatal(err)
	}
	if ops := heartbeat(2); len(ops) != 0 {
		t.Fatalf("the follower was handed %v", ops)
	}
	ops := heartbeat(1)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_SPLIT || ops[0].GetPartitionId() != 2 {
		t.Fatalf("the leader's heartbeat returned %v, want the requested SPLIT of 2", ops)
	}
	if ops[0].GetConfVer() != 2 {
		t.Errorf("operator conf_ver = %d, want the group's reported 2", ops[0].GetConfVer())
	}
}

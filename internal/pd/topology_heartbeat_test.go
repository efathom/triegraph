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
	// Sizing policies off: with them on, the two tiny adjacent partitions
	// get a policy MERGE on the first heartbeat, and a merge now holds its
	// donor's slot, so the requested split of 2 would rightly wait.
	n := singlePDWith(t, func(c *Config) { c.Sizing = SizingConfig{NoSplit: true, NoMerge: true} })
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

// Two splits planned before either is reported must not share a new id.
// The directory handed to Plan is a clone whose NextPID only moves when a
// split is REPORTED, so two Plan calls in a row saw the same id -- and two
// stores created the same partition.
func TestTwoInflightSplitsGetDistinctIDs(t *testing.T) {
	s := NewScheduler(SchedulerConfig{NoSplit: true, NoMerge: true})
	full := kv.FullRange()
	mid := full.Lo + (full.Hi-full.Lo)/2
	d := &Directory{
		Stores: map[uint64]*Store{1: {ID: 1}},
		Partitions: map[uint32]PartitionMeta{
			1: {ID: 1, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: full.Lo, Hi: mid}},
			2: {ID: 2, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: mid, Hi: full.Hi}},
		},
		NextPID: 3,
	}
	now := time.Now()
	_ = s.Request(rpc.Operator_SPLIT, 1)
	first := s.Plan(d.Clone(), now)
	_ = s.Request(rpc.Operator_SPLIT, 2)
	second := s.Plan(d.Clone(), now)
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("plans issued %d and %d operators, want 1 each", len(first), len(second))
	}
	if first[0].GetNewPartitionId() == second[0].GetNewPartitionId() {
		t.Fatalf("both splits were given partition id %d", first[0].GetNewPartitionId())
	}
}

// A merge holds BOTH partitions: the donor is being sealed and copied,
// and a split of it in the meantime would change it under the copy.
func TestAMergeHoldsItsDonorAgainstOtherOperators(t *testing.T) {
	s := NewScheduler(SchedulerConfig{NoSplit: true, NoMerge: true})
	full := kv.FullRange()
	mid := full.Lo + (full.Hi-full.Lo)/2
	d := &Directory{
		Stores: map[uint64]*Store{1: {ID: 1}},
		Partitions: map[uint32]PartitionMeta{
			1: {ID: 1, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: full.Lo, Hi: mid}},
			2: {ID: 2, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: mid, Hi: full.Hi}},
		},
		NextPID: 3,
	}
	now := time.Now()
	_ = s.Request(rpc.Operator_MERGE, 1) // 1 absorbs 2
	ops := s.Plan(d.Clone(), now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_MERGE || ops[0].GetSource() != 2 {
		t.Fatalf("Plan issued %v", ops)
	}
	_ = s.Request(rpc.Operator_SPLIT, 2)
	if ops := s.Plan(d.Clone(), now); len(ops) != 0 {
		t.Fatalf("a split of the donor was issued while the merge was in flight: %v", ops)
	}
	// The merge lands: 2 is gone. The split request for 2 is dropped (no
	// partition), and nothing is left in flight.
	delete(d.Partitions, 2)
	if ops := s.Plan(d.Clone(), now); len(ops) != 0 {
		t.Fatalf("after the merge landed Plan issued %v", ops)
	}
	if n := len(s.inflight); n != 0 {
		t.Fatalf("%d operators still in flight after the merge landed", n)
	}
}

// A leader whose apply is behind its own log reports a range PD has moved
// past. Two shapes: a merged-away donor reported as if alive, and a split
// parent reported with its pre-split range. Neither is news.
func TestStaleLeaderReportsDoNotRewriteTopology(t *testing.T) {
	n := singlePDWith(t, func(c *Config) { c.Sizing = SizingConfig{NoSplit: true, NoMerge: true} })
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
	report := func(pid uint32, lo, hi, rangeIndex uint64) {
		t.Helper()
		if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store: &rpc.StorePb{Id: 1, Addr: "s1"},
			Partitions: []*rpc.PartitionMetaPb{{
				Id: pid, Voters: []uint64{1}, Leader: 1, ConfVer: 1,
				RangeLo: lo, RangeHi: hi, RangeIndex: rangeIndex,
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 1 absorbed 2 at log index 50.
	report(1, full.Lo, full.Hi, 50)
	if _, ok := n.State().Directory().Partitions[2]; ok {
		t.Fatal("the merge was not recorded")
	}
	// ZOMBIE: a replica of 2 that never applied the merge reports 2 alive.
	report(2, mid, full.Hi, 0)
	if _, ok := n.State().Directory().Partitions[2]; ok {
		t.Fatal("a merged-away partition was resurrected by a stale report")
	}
	// 1 splits at index 80: the child 3 reports first (its record carries
	// the parent's split index), narrowing 1.
	report(3, mid, full.Hi, 80)
	d := n.State().Directory()
	if _, ok := d.Partitions[3]; !ok || d.Partitions[1].Range.Hi != mid {
		t.Fatalf("the split was not recorded: %+v", d.Partitions)
	}
	// LAGGING PARENT: 1's leader, parked before index 80, still reports the
	// whole keyspace with the merge's index 50. Not news.
	report(1, full.Lo, full.Hi, 50)
	d = n.State().Directory()
	if _, ok := d.Partitions[3]; !ok {
		t.Fatal("a lagging parent report merged the live child back")
	}
	// The same claim from a report BEYOND the split's index is a real
	// merge, and is taken.
	report(1, full.Lo, full.Hi, 120)
	if _, ok := n.State().Directory().Partitions[3]; ok {
		t.Fatal("a genuine later merge was ignored")
	}
}

// A store reporting its replica stopped is recorded against that voter,
// survives a PD snapshot, and is cleared when the store reports it running
// again. A store that is not a voter cannot mark one.
func TestAHeartbeatRecordsAStoppedReplica(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := srv.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"},
			{Id: 3, Addr: "s3"}, {Id: 4, Addr: "s4"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2, 3}}},
	}); err != nil {
		t.Fatal(err)
	}
	beat := func(store uint64, stopped bool) {
		t.Helper()
		if _, err := srv.StoreHeartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store:      &rpc.StorePb{Id: store, Addr: "s"},
			Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2, 3}, Stopped: stopped}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	stopped := func() []uint64 { return n.State().Directory().Partitions[1].StoppedReplicas }

	beat(2, true)
	if got := stopped(); len(got) != 1 || got[0] != 2 {
		t.Fatalf("stopped replicas = %v, want [2]", got)
	}
	_, b, err := n.State().SnapshotAt()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewState()
	if err := restored.Restore(b); err != nil {
		t.Fatal(err)
	}
	if got := restored.Directory().Partitions[1].StoppedReplicas; len(got) != 1 || got[0] != 2 {
		t.Fatalf("stopped replicas after a PD snapshot = %v, want [2]", got)
	}

	beat(4, true) // not a voter
	if got := stopped(); len(got) != 1 || got[0] != 2 {
		t.Fatalf("a non-voter marked a replica stopped: %v", got)
	}
	beat(2, false)
	if got := stopped(); len(got) != 0 {
		t.Fatalf("stopped replicas = %v after store 2 reported running", got)
	}
}

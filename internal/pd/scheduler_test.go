package pd

import (
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

func dirWith(t *testing.T, now time.Time, stores []uint64, parts map[uint32][]uint64) *Directory {
	t.Helper()
	d := NewDirectory()
	for _, id := range stores {
		d.Stores[id] = &Store{ID: id, Addr: "a", LastHeartbeat: now, Capacity: 100, Available: 50}
	}
	for pid, voters := range parts {
		d.Partitions[pid] = PartitionMeta{ID: pid, Voters: voters, Leader: voters[0], ConfVer: 1}
	}
	return d
}

func kinds(ops []*rpc.Operator) []rpc.Operator_Kind {
	out := make([]rpc.Operator_Kind, 0, len(ops))
	for _, o := range ops {
		out = append(out, o.GetKind())
	}
	return out
}

func TestPlanRepairsUnderReplication(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2}})

	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_ADD_REPLICA {
		t.Fatalf("ops = %v, want one ADD_REPLICA", kinds(ops))
	}
	if tgt := ops[0].GetTarget(); tgt == 1 || tgt == 2 {
		t.Errorf("target %d already holds a replica", tgt)
	}
	if ops[0].GetConfVer() != 1 {
		t.Errorf("operator conf_ver = %d, want the partition's 1", ops[0].GetConfVer())
	}
}

// A store that missed ONE heartbeat is not a dead store.
func TestPlanIgnoresADisconnectedStore(t *testing.T) {
	now := time.Now()
	cfg := DefaultTimeouts()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2, Timeouts: cfg})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3}})
	d.Stores[3].LastHeartbeat = now.Add(-cfg.Disconnect - time.Second)

	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Errorf("ops = %v; a disconnected store must not trigger a move", kinds(ops))
	}
}

func TestPlanReplacesADownStore(t *testing.T) {
	now := time.Now()
	cfg := DefaultTimeouts()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2, Timeouts: cfg})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3}})
	d.Stores[3].LastHeartbeat = now.Add(-cfg.Down - time.Minute)

	ops := s.Plan(d, now)
	if len(ops) == 0 {
		t.Fatal("a down store's replica was not replaced")
	}
	if ops[0].GetKind() != rpc.Operator_ADD_REPLICA || ops[0].GetTarget() != 4 {
		t.Errorf("op = %v target %d, want ADD_REPLICA to the only free store 4",
			ops[0].GetKind(), ops[0].GetTarget())
	}
}

func TestPlanRemovesAnExcessReplica(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3, 4}})

	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_REMOVE_REPLICA {
		t.Fatalf("ops = %v, want one REMOVE_REPLICA", kinds(ops))
	}
}

// Correctness first, balance second.
func TestReplicaCorrectnessOutranksBalance(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 8, LeaderImbalance: 0.1})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2}})
	d.Partitions[2] = PartitionMeta{ID: 2, Voters: []uint64{1, 2, 3}, Leader: 1, ConfVer: 1}

	ops := s.Plan(d, now)
	if len(ops) == 0 {
		t.Fatal("nothing was scheduled")
	}
	if ops[0].GetKind() != rpc.Operator_ADD_REPLICA {
		t.Errorf("first op is %v; replica-count correctness must come before balance",
			ops[0].GetKind())
	}
}

func TestPlanIsRateLimitedPerStore(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 1})
	parts := map[uint32][]uint64{}
	for i := uint32(1); i <= 10; i++ {
		parts[i] = []uint64{1, 2}
	}
	d := dirWith(t, now, []uint64{1, 2, 3}, parts)

	ops := s.Plan(d, now)
	if len(ops) > 1 {
		t.Errorf("scheduled %d operators against one free store with MaxOpsPerStore=1", len(ops))
	}
}

func TestAckReleasesTheSlot(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 1})
	d := dirWith(t, now, []uint64{1, 2, 3}, map[uint32][]uint64{1: {1, 2}, 2: {1, 2}})

	first := s.Plan(d, now)
	if len(first) != 1 {
		t.Fatalf("first pass scheduled %d, want 1", len(first))
	}
	if again := s.Plan(d, now); len(again) != 0 {
		t.Errorf("second pass scheduled %d while one is in flight", len(again))
	}
	s.Ack(first[0].GetPartitionId())
	if third := s.Plan(d, now); len(third) != 1 {
		t.Errorf("after Ack the scheduler produced %d operators, want 1", len(third))
	}
}

// A scheduler that always has something to do is one that never converges.
func TestPlanIsEmptyWhenHealthy(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2, LeaderImbalance: 0.25})
	d := dirWith(t, now, []uint64{1, 2, 3}, map[uint32][]uint64{
		1: {1, 2, 3}, 2: {1, 2, 3}, 3: {1, 2, 3},
	})
	// Real ranges that tile the keyspace: a healthy cluster is one whose
	// partitions are correctly replicated, correctly sized AND correctly
	// covering, and the sizing policy needs the third to be true.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, Leader: 1, ConfVer: 1,
		Range: kv.VIDRange{Lo: 0, Hi: 100}}
	d.Partitions[2] = PartitionMeta{ID: 2, Voters: []uint64{1, 2, 3}, Leader: 2, ConfVer: 1,
		Range: kv.VIDRange{Lo: 100, Hi: 200}}
	d.Partitions[3] = PartitionMeta{ID: 3, Voters: []uint64{1, 2, 3}, Leader: 3, ConfVer: 1,
		Range: kv.VIDRange{Lo: 200, Hi: ^uint64(0)}}
	// Each is comfortably between the merge and split thresholds.
	for _, id := range []uint64{1, 2, 3} {
		d.Stores[id].PartitionBytes = map[uint32]uint64{1: 8 << 30, 2: 8 << 30, 3: 8 << 30}
	}

	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Errorf("a healthy cluster produced %v", kinds(ops))
	}
}

// GATE: an operator whose effect has landed must free its partition.
//
// This is the regression test for the defect that made the whole control
// plane inert. Ack was the only thing that cleared the in-flight map and
// nothing outside a test ever called it, so the first operator PD issued for
// a partition excluded that partition from every later pass — repair, split,
// merge and leader balance alike — until a PD failover replaced the
// Scheduler. The scheduler must retire an operator from the evidence in the
// directory, because that is the signal no caller can forget to send.
func TestPlanRetiresAnOperatorTheDirectoryShowsIsDone(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3}, map[uint32][]uint64{1: {1, 2}})

	first := s.Plan(d, now)
	if len(first) != 1 || first[0].GetKind() != rpc.Operator_ADD_REPLICA {
		t.Fatalf("first pass = %v, want one ADD_REPLICA", kinds(first))
	}
	if again := s.Plan(d, now); len(again) != 0 {
		t.Fatalf("second pass scheduled %v while one is in flight", kinds(again))
	}

	// The store ran it: the new voter now appears in the directory, and the
	// membership change bumped the epoch.
	p := d.Partitions[1]
	d.Partitions[1] = PartitionMeta{
		ID: 1, Voters: append(append([]uint64(nil), p.Voters...), first[0].GetTarget()),
		Leader: p.Leader, ConfVer: p.ConfVer + 1,
	}

	// Nothing more to do for this partition — but crucially, the slot is
	// free, which the next case proves.
	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Fatalf("a fully replicated partition still produced %v", kinds(ops))
	}
	// Lose a voter again. A wedged scheduler answers with nothing here.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1}, Leader: 1, ConfVer: 3}
	if ops := s.Plan(d, now); len(ops) != 1 {
		t.Fatalf("after its operator landed the partition scheduled %v, want a repair — "+
			"the slot was never released", kinds(ops))
	}
}

// An operator PD has moved past can never complete, so it must not hold a
// slot. cluster.ApplyOperator refuses an operator whose conf_ver no longer
// matches the group's, so waiting for one is waiting forever.
func TestPlanRetiresASupersededOperator(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3}, map[uint32][]uint64{1: {1, 2}})

	if ops := s.Plan(d, now); len(ops) != 1 {
		t.Fatalf("first pass = %v, want one operator", kinds(ops))
	}
	// A membership change from somewhere else. The partition is still
	// under-replicated, but the epoch the operator carries is stale.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 9}
	if ops := s.Plan(d, now); len(ops) != 1 {
		t.Fatalf("a superseded operator kept the slot: got %v", kinds(ops))
	}
}

// An operator nobody ever ran must age out. It can be issued and never
// executed — the store that should run it restarts, or the heartbeat
// carrying it is the one that fails — and the partition must not be excluded
// from scheduling for the life of the PD leader because of it.
func TestPlanExpiresALostOperator(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 3, MaxOpsPerStore: 2, MaxOperatorAge: time.Minute,
	})
	d := dirWith(t, now, []uint64{1, 2, 3}, map[uint32][]uint64{1: {1, 2}})

	if ops := s.Plan(d, now); len(ops) != 1 {
		t.Fatalf("first pass = %v, want one operator", kinds(ops))
	}
	// Keep the stores heartbeating as time moves, or they age into
	// Disconnected and the scheduler declines to place a replica for a
	// reason that has nothing to do with the operator's age.
	beat := func(at time.Time) {
		for _, st := range d.Stores {
			st.LastHeartbeat = at
		}
	}

	beat(now.Add(59 * time.Second))
	if ops := s.Plan(d, now.Add(59*time.Second)); len(ops) != 0 {
		t.Errorf("an operator inside its age was re-issued: %v", kinds(ops))
	}
	beat(now.Add(61 * time.Second))
	if ops := s.Plan(d, now.Add(61*time.Second)); len(ops) != 1 {
		t.Fatalf("a lost operator never expired: got %v", kinds(ops))
	}
}

// An operator goes to exactly one store, and that store is the leader.
//
// Every operator ends in a proposal to the partition's Raft group, and the
// leader is the one replica that can make all of them. Broadcasting to every
// voter had all three run the same instruction, two of them losing the epoch
// check; worse, an ADD_REPLICA could reach a store that was not a voter and
// had no group to propose to.
func TestOperatorsGoToTheLeaderAlone(t *testing.T) {
	now := time.Now()
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2}})
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Leader: 2, ConfVer: 1}

	var got []uint64
	for _, store := range []uint64{1, 2, 3, 4} {
		// A fresh scheduler each time: Plan records what it issued, and the
		// question here is who each store would be handed, not what survives
		// one pass.
		s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
		if ops := s.OperatorsFor(store, d, now); len(ops) > 0 {
			got = append(got, store)
		}
	}
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("operator delivered to stores %v, want only the leader (2)", got)
	}
}

// With no leader known, delivery still picks exactly one store, and picks it
// deterministically — two heartbeats arriving in either order must agree
// about who was asked.
func TestOperatorsFallBackToTheLowestVoter(t *testing.T) {
	now := time.Now()
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {3, 2}})
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{3, 2}, Leader: 0, ConfVer: 1}

	var got []uint64
	for _, store := range []uint64{1, 2, 3, 4} {
		s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
		if ops := s.OperatorsFor(store, d, now); len(ops) > 0 {
			got = append(got, store)
		}
	}
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("operator delivered to stores %v, want only the lowest voter (2)", got)
	}
}

// A replica its own store reported STOPPED is lost, however up the store
// is: the partition gets a replacement, and the stopped one is what goes.
func TestPlanReplacesAStoppedReplica(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3}})
	p := d.Partitions[1]
	p.StoppedReplicas = []uint64{2}
	d.Partitions[1] = p

	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_ADD_REPLICA || ops[0].GetTarget() != 4 {
		t.Fatalf("ops = %v, want ADD_REPLICA to store 4", ops)
	}

	s = NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d = dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3, 4}})
	p = d.Partitions[1]
	p.StoppedReplicas = []uint64{2}
	d.Partitions[1] = p
	ops = s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_REMOVE_REPLICA || ops[0].GetTarget() != 2 {
		t.Fatalf("ops = %v, want REMOVE_REPLICA of the stopped replica on store 2", ops)
	}
}

// A retired store stays in the directory, heartbeat and free space and
// all: no policy may place a replica or a leader on it.
func TestNothingIsPlacedOnARetiredStore(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	d := NewDirectory()
	for id := uint64(1); id <= 4; id++ {
		d.Stores[id] = &Store{ID: id, LastHeartbeat: now, Available: 10}
	}
	d.Stores[9] = &Store{ID: 9, LastHeartbeat: now, Available: 1 << 40, Explicit: StoreTombstone}
	// Two voters, so the replica policy adds one; and every leader on 1,
	// so leader balance moves some.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 9}, Leader: 1, ConfVer: 1}
	for pid := uint32(2); pid <= 6; pid++ {
		d.Partitions[pid] = PartitionMeta{ID: pid, Voters: []uint64{1, 2, 9}, Leader: 1, ConfVer: 1}
	}
	s := NewScheduler(SchedulerConfig{Replicas: 3, LeaderImbalance: 0.1, NoSplit: true, NoMerge: true})
	var ops []*rpc.Operator
	for i := 0; i < 10; i++ {
		ops = append(ops, s.Plan(d, now)...)
	}
	if len(ops) == 0 {
		t.Fatal("the scheduler planned nothing; the test exercises no placement")
	}
	for _, op := range ops {
		if op.GetKind() != rpc.Operator_REMOVE_REPLICA && op.GetTarget() == 9 {
			t.Errorf("%v targets retired store 9", op)
		}
	}
}

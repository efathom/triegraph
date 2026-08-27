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

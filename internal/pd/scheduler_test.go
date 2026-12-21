package pd

import (
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// dirWith is a directory of Up stores each reporting room for any copy, and
// partitions led by their first voter.
func dirWith(t *testing.T, now time.Time, stores []uint64, parts map[uint32][]uint64) *Directory {
	t.Helper()
	d := NewDirectory()
	for _, id := range stores {
		d.Stores[id] = &Store{ID: id, Addr: "a", LastHeartbeat: now, Capacity: 1 << 40, Available: 1 << 39}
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

	// The first step of an add: a placeholder on the target.
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA {
		t.Fatalf("ops = %v, want one CREATE_REPLICA", kinds(ops))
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
	if ops[0].GetKind() != rpc.Operator_CREATE_REPLICA || ops[0].GetTarget() != 4 {
		t.Errorf("op = %v target %d, want CREATE_REPLICA on the only free store 4",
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
	if ops[0].GetKind() != rpc.Operator_CREATE_REPLICA {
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
	if len(first) != 1 || first[0].GetKind() != rpc.Operator_CREATE_REPLICA {
		t.Fatalf("first pass = %v, want one CREATE_REPLICA", kinds(first))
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
	// Two free stores: the abandoned add's store is avoided for a while
	// (AvoidHold), so the re-plan goes to the other.
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2}})

	if ops := s.Plan(d, now); len(ops) != 1 {
		t.Fatalf("first pass = %v, want one operator", kinds(ops))
	}
	// A membership change from somewhere else. The partition is still
	// under-replicated, but the epoch the operator carries is stale.
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 9}
	if ops := s.Plan(d, now); len(ops) != 1 || ops[0].GetConfVer() != 9 {
		t.Fatalf("a superseded operator kept the slot: got %v", ops)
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
	// Four voters where the policy wants three: a REMOVE_REPLICA, which
	// the group proposes. (A CREATE_REPLICA alone is its target's to run.)
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2, 3, 4}})
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3, 4}, Leader: 2, ConfVer: 1}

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
	d := dirWith(t, now, []uint64{1, 2, 3, 4, 5}, map[uint32][]uint64{1: {3, 2, 5, 4}})
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{3, 2, 5, 4}, Leader: 0, ConfVer: 1}

	var got []uint64
	for _, store := range []uint64{1, 2, 3, 4, 5} {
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
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA || ops[0].GetTarget() != 4 {
		t.Fatalf("ops = %v, want CREATE_REPLICA on store 4", ops)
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

// repairFixture is partition 1 on stores 1-3, led by 1 at conf_ver 5, with
// store 2 down for good and store 4 free: a repair onto store 4.
func repairFixture(now time.Time) *Directory {
	d := NewDirectory()
	for id := uint64(1); id <= 4; id++ {
		d.Stores[id] = &Store{ID: id, LastHeartbeat: now, Available: 50}
	}
	d.Stores[2].LastHeartbeat = now.Add(-DefaultTimeouts().Down - time.Minute)
	d.Partitions[1] = PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Leader: 1, ConfVer: 5,
		Range: kv.VIDRange{Lo: 10, Hi: 90},
	}
	return d
}

// heartbeat is every live store's heartbeat at now: each is handed what PD
// has for it, in store order. Store 2, dead in repairFixture, sends none.
func heartbeat(s *Scheduler, d *Directory, now time.Time) []*rpc.Operator {
	for id, st := range d.Stores {
		if id != 2 {
			st.LastHeartbeat = now
		}
	}
	var out []*rpc.Operator
	for _, id := range sortedStores(d) {
		if id != 2 {
			out = append(out, s.OperatorsFor(id, d, now)...)
		}
	}
	return out
}

func wantOp(t *testing.T, ops []*rpc.Operator, kind rpc.Operator_Kind, target, confVer uint64) *rpc.Operator {
	t.Helper()
	if len(ops) != 1 || ops[0].GetKind() != kind || ops[0].GetTarget() != target || ops[0].GetConfVer() != confVer {
		t.Fatalf("ops = %v, want one %v of store %d at conf_ver %d", ops, kind, target, confVer)
	}
	return ops[0]
}

// A repair adds its replica the way every add goes: an empty placeholder
// on the target, made a learner, filled by a copy, and only then given a
// vote. The dead voter goes last.
func TestRepairAddsLearnerFirst(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := repairFixture(now)
	tick := func() []*rpc.Operator {
		now = now.Add(time.Second)
		return heartbeat(s, d, now)
	}

	create := wantOp(t, tick(), rpc.Operator_CREATE_REPLICA, 4, 5)
	if create.GetRangeLo() != 10 || create.GetRangeHi() != 90 || len(create.GetVoters()) != 3 {
		t.Fatalf("CREATE_REPLICA = %v, want the partition's range [10,90) and its 3 voters", create)
	}
	if executorFor(create, d) != 4 {
		t.Fatalf("CREATE_REPLICA is run by store %d, want its target 4", executorFor(create, d))
	}
	// Not done until the target reports the placeholder: it is sent again.
	wantOp(t, tick(), rpc.Operator_CREATE_REPLICA, 4, 5)
	// A store that lists the partition with data holds an old replica the
	// order cannot answer for. That is not the step done either.
	d.Stores[4].Filled = []uint32{1}
	wantOp(t, tick(), rpc.Operator_CREATE_REPLICA, 4, 5)

	d.Stores[4].Filled, d.Stores[4].Placeholders = nil, []uint32{1}
	wantOp(t, tick(), rpc.Operator_ADD_LEARNER, 4, 5)

	// The leader reports the learner. Not a voter while it is empty.
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 6
	d.Partitions[1] = p
	for range 3 {
		if ops := tick(); len(ops) != 0 {
			t.Fatalf("ops = %v while the learner is an unfilled placeholder, want none", ops)
		}
	}

	// A copy fills it, and the leader reports it caught up with the log.
	d.Stores[4].Placeholders, d.Stores[4].Filled = nil, []uint32{1}
	s.ObserveProgress(1, 500, map[uint64]uint64{4: 500})
	wantOp(t, tick(), rpc.Operator_ADD_REPLICA, 4, 6)

	p = d.Partitions[1]
	p.Voters, p.Learners, p.ConfVer = []uint64{1, 2, 3, 4}, nil, 7
	d.Partitions[1] = p
	wantOp(t, tick(), rpc.Operator_REMOVE_REPLICA, 2, 7)
}

// The sequence lives in the directory, not in the leader's memory: a PD
// that has just taken over finds the learner and promotes it, rather than
// starting another add.
func TestAddSequenceResumesAfterPDLeaderChange(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	d := repairFixture(now)
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 6
	d.Partitions[1] = p
	d.Stores[4].Filled = []uint32{1}

	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	// The leader's heartbeat, to the new PD leader: its learner's progress.
	s.ObserveProgress(1, 500, map[uint64]uint64{4: 499})
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_REPLICA, 4, 6)

	// The same through a term change on one scheduler, one step earlier:
	// a placeholder the old leader had made is made a learner, not made
	// again.
	now = now.Add(time.Second)
	d = repairFixture(now)
	s.Lead(1)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	d.Stores[4].Placeholders = []uint32{1}
	s.Lead(2)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_LEARNER, 4, 5)
}

// An add that has not finished in AddTimeout is abandoned: its learner is
// removed, and the store is not taken up again straight away.
func TestAnAbandonedAddRemovesItsLearner(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: time.Hour})
	d := repairFixture(now)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	d.Stores[4].Placeholders = []uint32{1}
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_LEARNER, 4, 5)
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 6
	d.Partitions[1] = p

	// Never filled. Inside the timeout PD waits.
	now = now.Add(59 * time.Minute)
	if ops := heartbeat(s, d, now); len(ops) != 0 {
		t.Fatalf("ops = %v inside AddTimeout, want none", ops)
	}
	now = now.Add(2 * time.Minute)
	rm := wantOp(t, heartbeat(s, d, now), rpc.Operator_REMOVE_LEARNER, 4, 6)
	if executorFor(rm, d) != 1 {
		t.Fatalf("REMOVE_LEARNER is run by store %d, want the leader 1", executorFor(rm, d))
	}

	// The learner is gone; the store still lists its placeholder until it
	// drops it. It is not made a learner again.
	p = d.Partitions[1]
	p.Learners, p.ConfVer = nil, 7
	d.Partitions[1] = p
	for range 3 {
		now = now.Add(time.Second)
		for _, op := range heartbeat(s, d, now) {
			if op.GetTarget() == 4 {
				t.Fatalf("%v: the abandoned store was taken up again", op)
			}
		}
	}
}

// An add whose partition changes membership under it, by anything but its
// own step, is abandoned and planned again at the conf_ver the directory
// now has: no order carrying the old one is sent.
func TestAnAddWhoseConfVerMovesIsPlannedAgain(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := repairFixture(now)
	d.Stores[5] = &Store{ID: 5, LastHeartbeat: now, Available: 10}
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	d.Stores[4].Placeholders = []uint32{1}
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_LEARNER, 4, 5)
	// The learner lands, and the partition's membership moves once more
	// by something this add did not do.
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 7
	d.Partitions[1] = p
	now = now.Add(time.Second)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_REMOVE_LEARNER, 4, 7)

	// The learner goes; store 4 still lists its placeholder until it drops
	// it. The add is planned again on store 5, at the conf_ver now, not
	// taken up again on store 4, racing that drop.
	p = d.Partitions[1]
	p.Learners, p.ConfVer = nil, 8
	d.Partitions[1] = p
	now = now.Add(time.Second)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 5, 8)
	for range 3 {
		now = now.Add(time.Second)
		for _, op := range heartbeat(s, d, now) {
			if op.GetConfVer() != d.Partitions[1].ConfVer || op.GetTarget() == 4 {
				t.Fatalf("%v: want nothing on store 4, at conf_ver %d", op, d.Partitions[1].ConfVer)
			}
		}
	}
}

// A move's add ends by vacating its source: REMOVE_REPLICA, or, when the
// source leads, MOVE_REPLICA, which hands leadership to the new voter
// before removing it.
func TestAFinishedMoveVacatesItsSource(t *testing.T) {
	for _, leader := range []uint64{1, 3} {
		now := time.UnixMilli(1_800_000_000_000)
		d := repairFixture(now)
		d.Stores[2].LastHeartbeat = now
		d.Partitions[1] = PartitionMeta{
			ID: 1, Voters: []uint64{1, 2, 3, 4}, Leader: leader, ConfVer: 9,
			Range: kv.VIDRange{Lo: 10, Hi: 90},
		}
		s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
		s.pending[1] = addIntent{target: 4, source: 3, started: now, confVer: 8}
		ops := s.Plan(d, now)
		if leader == 3 {
			if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_MOVE_REPLICA ||
				ops[0].GetSource() != 3 || ops[0].GetTarget() != 4 || ops[0].GetConfVer() != 9 {
				t.Fatalf("source leads: ops = %v, want MOVE_REPLICA 3 -> 4 at 9", ops)
			}
			continue
		}
		wantOp(t, ops, rpc.Operator_REMOVE_REPLICA, 3, 9)
	}
}

// An add is abandoned at once, learner removed, when it can no longer
// finish -- its target store is down -- or is no longer wanted: the voter
// it was replacing is back.
func TestAnAddThatCannotFinishOrIsNotWantedIsAbandoned(t *testing.T) {
	learnerOn4 := func(now time.Time) (*Scheduler, *Directory) {
		s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
		d := repairFixture(now)
		wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
		d.Stores[4].Placeholders = []uint32{1}
		wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_LEARNER, 4, 5)
		p := d.Partitions[1]
		p.Learners, p.ConfVer = []uint64{4}, 6
		d.Partitions[1] = p
		return s, d
	}
	now := time.UnixMilli(1_800_000_000_000)

	s, d := learnerOn4(now)
	now = now.Add(time.Second)
	d.Stores[4].LastHeartbeat = now.Add(-DefaultTimeouts().Down)
	if ops := s.OperatorsFor(1, d, now); len(ops) != 1 || ops[0].GetKind() != rpc.Operator_REMOVE_LEARNER {
		t.Fatalf("target down: ops = %v, want its learner removed", ops)
	}

	s, d = learnerOn4(now)
	now = now.Add(time.Second)
	d.Stores[2].LastHeartbeat = now
	if ops := s.OperatorsFor(1, d, now); len(ops) != 1 || ops[0].GetKind() != rpc.Operator_REMOVE_LEARNER {
		t.Fatalf("voter back: ops = %v, want the learner removed", ops)
	}
}

// A learner is given a vote only once it is filled AND has caught up with
// the log: its match, as the leader reports it, within PromoteLag of the
// leader's commit. A filled learner still replaying the log behind its
// copy would be a voter that holds less than the quorum it joins.
func TestALaggingLearnerIsNotPromoted(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	d := repairFixture(now)
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 6
	d.Partitions[1] = p
	d.Stores[4].Filled = []uint32{1}
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})

	if ops := heartbeat(s, d, now); len(ops) != 0 {
		t.Fatalf("ops = %v with no progress reported, want none", ops)
	}
	s.ObserveProgress(1, 1000, map[uint64]uint64{4: 1000 - PromoteLag - 1})
	now = now.Add(time.Second)
	if ops := heartbeat(s, d, now); len(ops) != 0 {
		t.Fatalf("ops = %v for a learner %d entries behind, want none", ops, PromoteLag+1)
	}
	s.ObserveProgress(1, 1010, map[uint64]uint64{4: 1010 - PromoteLag})
	now = now.Add(time.Second)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_REPLICA, 4, 6)
}

// An add PD adopted from a learner already there -- one added for
// analytics, as like as not -- is abandoned without removing that learner
// once it is filled: it serves reads. An unfilled one serves nothing, and
// is removed.
func TestAnAbandonedAddKeepsAFilledAdoptedLearner(t *testing.T) {
	for _, filled := range []bool{true, false} {
		now := time.UnixMilli(1_800_000_000_000)
		d := repairFixture(now)
		p := d.Partitions[1]
		p.Learners, p.ConfVer = []uint64{4}, 6
		d.Partitions[1] = p
		if filled {
			d.Stores[4].Filled = []uint32{1} // and never caught up
		} else {
			d.Stores[4].Placeholders = []uint32{1}
		}
		s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: time.Hour})
		if ops := heartbeat(s, d, now); len(ops) != 0 {
			t.Fatalf("filled %v: ops = %v, want none while it waits", filled, ops)
		}
		now = now.Add(61 * time.Minute)
		var removed bool
		for _, op := range heartbeat(s, d, now) {
			removed = removed || op.GetKind() == rpc.Operator_REMOVE_LEARNER
		}
		if removed == filled {
			t.Errorf("filled %v: learner removed on abandon = %v, want %v", filled, removed, !filled)
		}
	}
}

// Two adds abandoned on one partition, on two stores, keep both stores
// avoided while each lists its placeholder: the second does not free the
// first. The third add goes to a third store.
func TestTwoAbandonedStoresAreBothAvoided(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := repairFixture(now)
	d.Stores[5] = &Store{ID: 5, LastHeartbeat: now, Available: 40}
	d.Stores[6] = &Store{ID: 6, LastHeartbeat: now, Available: 30}
	setLearners := func(learners []uint64, confVer uint64) {
		p := d.Partitions[1]
		p.Learners, p.ConfVer = learners, confVer
		d.Partitions[1] = p
	}
	tick := func() []*rpc.Operator {
		now = now.Add(time.Second)
		return heartbeat(s, d, now)
	}
	// abandon runs an add on store id from conf_ver v up to its learner,
	// moves the conf_ver by two under it, and lets the removal land.
	abandon := func(id, v uint64) {
		t.Helper()
		wantOp(t, tick(), rpc.Operator_CREATE_REPLICA, id, v)
		d.Stores[id].Placeholders = []uint32{1}
		wantOp(t, tick(), rpc.Operator_ADD_LEARNER, id, v)
		setLearners([]uint64{id}, v+2)
		wantOp(t, tick(), rpc.Operator_REMOVE_LEARNER, id, v+2)
		setLearners(nil, v+3) // the placeholder stays listed
	}
	abandon(4, 5)
	abandon(5, 8)
	wantOp(t, tick(), rpc.Operator_CREATE_REPLICA, 6, 11)
}

// An add abandoned while its CREATE_REPLICA is out may see no placeholder
// listed yet; the store's next heartbeat may list one. The store is
// avoided for at least AvoidHold all the same, so it is not taken up again
// just as its placeholder appears.
func TestAStoreAbandonedBeforeItListsItsPlaceholderIsStillAvoided(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := repairFixture(now)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	// The conf_ver moves under the order before store 4 reports anything.
	p := d.Partitions[1]
	p.ConfVer = 6
	d.Partitions[1] = p
	now = now.Add(time.Second)
	if ops := heartbeat(s, d, now); len(ops) != 0 {
		t.Fatalf("ops = %v right after the abandon, want none: store 4 is avoided", ops)
	}
	// A heartbeat later the placeholder the order made is listed.
	d.Stores[4].Placeholders = []uint32{1}
	now = now.Add(time.Second)
	if ops := heartbeat(s, d, now); len(ops) != 0 {
		t.Fatalf("ops = %v as its placeholder appears, want none: store 4 is avoided", ops)
	}
	// Past the hold, with nothing listed, it may be taken again.
	d.Stores[4].Placeholders = nil
	now = now.Add(AvoidHold)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 6)
}

// stuckFixture is partition 1 on stores 1-3 alone, led by 1 at conf_ver
// 5, with store 2's replica stopped -- a merge acceptor stuck on its
// donor -- and no free store to repair it onto.
func stuckFixture(now time.Time) *Directory {
	d := NewDirectory()
	for id := uint64(1); id <= 3; id++ {
		d.Stores[id] = &Store{ID: id, LastHeartbeat: now, Available: 50}
	}
	d.Partitions[1] = PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Leader: 1, ConfVer: 5,
		Range: kv.VIDRange{Lo: 10, Hi: 90}, StoppedReplicas: []uint64{2},
	}
	return d
}

// With no free store, a stopped replica is removed first, and then added
// back on its own store by the sequence every add takes: the removal's
// conf_ver is the one the re-add is planned at.
func TestAStoppedReplicaWithNoFreeStoreIsRebuiltInPlace(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := stuckFixture(now)
	wantOp(t, s.Plan(d, now), rpc.Operator_REMOVE_REPLICA, 2, 5)

	// The leader applies the removal. Store 2 still lists its stopped
	// replica until it drops it: the order is sent again until then.
	p := d.Partitions[1]
	p.Voters, p.StoppedReplicas, p.ConfVer = []uint64{1, 3}, nil, 6
	d.Partitions[1] = p
	now = now.Add(time.Second)
	create := wantOp(t, s.Plan(d, now), rpc.Operator_CREATE_REPLICA, 2, 6)
	if create.GetRangeLo() != 10 || create.GetRangeHi() != 90 {
		t.Fatalf("CREATE_REPLICA = %v, want the partition's range [10,90)", create)
	}
	d.Stores[2].Placeholders = []uint32{1}
	now = now.Add(time.Second)
	wantOp(t, s.Plan(d, now), rpc.Operator_ADD_LEARNER, 2, 6)
	p = d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{2}, 7
	d.Partitions[1] = p
	d.Stores[2].Placeholders, d.Stores[2].Filled = nil, []uint32{1}
	s.ObserveProgress(1, 100, map[uint64]uint64{2: 100})
	now = now.Add(time.Second)
	wantOp(t, s.Plan(d, now), rpc.Operator_ADD_REPLICA, 2, 7)
}

// A stopped replica is never removed when what is left would be short of
// a quorum of live voters: with store 3 down as well, the removal would
// leave two voters, one of them dead. With a free store the replacement
// is added first; with none, nothing is done.
func TestAStoppedReplicaIsNotRemovedBelowAQuorum(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	d := stuckFixture(now)
	d.Stores[3].LastHeartbeat = now.Add(-DefaultTimeouts().Down - time.Minute)
	for i := range 3 {
		if ops := s.Plan(d, now.Add(time.Duration(i)*time.Second)); len(ops) != 0 {
			t.Fatalf("ops = %v with one live voter of three and no free store, want none", ops)
		}
	}

	d.Stores[4] = &Store{ID: 4, LastHeartbeat: now, Available: 50}
	wantOp(t, s.Plan(d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
}

// A repair's target must have room for the copy: free space at least the
// partition's size and the margin a store keeps when it takes one. A store
// that reports no capacity is not known to be full, and stays eligible,
// after every store known to have room.
func TestARepairTargetNeedsRoomForTheCopy(t *testing.T) {
	const size = 1 << 30
	now := time.UnixMilli(1_800_000_000_000)
	for _, tc := range []struct {
		name   string
		stores map[uint64]*Store // stores 4 and up
		want   uint64
	}{
		{"too small is no target", map[uint64]*Store{
			4: {Capacity: 1 << 40, Available: size + snapfile.Margin(size) - 1},
		}, 0},
		{"just enough room", map[uint64]*Store{
			4: {Capacity: 1 << 40, Available: size + snapfile.Margin(size)},
		}, 4},
		{"unknown sorts last", map[uint64]*Store{
			4: {Available: 1 << 40},
			5: {Capacity: 1 << 40, Available: 2 * size},
		}, 5},
		{"unknown is still eligible", map[uint64]*Store{
			4: {Available: 0},
			5: {Capacity: 1 << 40, Available: size},
		}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := repairFixture(now)
			d.Stores[1].PartitionBytes = map[uint32]uint64{1: size}
			delete(d.Stores, 4)
			for id, st := range tc.stores {
				st.ID, st.LastHeartbeat = id, now
				d.Stores[id] = st
			}
			s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
			ops := s.Plan(d, now)
			if tc.want == 0 {
				for _, op := range ops {
					if op.GetKind() == rpc.Operator_CREATE_REPLICA {
						t.Fatalf("%v on a store without room for the copy", op)
					}
				}
				return
			}
			wantOp(t, ops, rpc.Operator_CREATE_REPLICA, tc.want, 5)
		})
	}
}

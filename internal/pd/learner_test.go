package pd

import (
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// A learner is not a replica. The scheduler's replica-count policy exists
// to notice an under-replicated partition; if a learner counted, a
// partition one voter short of its target would look healthy and stay
// that way. That is the one way learners can cost data rather than
// correctness, so it is checked directly.
func TestLearnersDoNotCountTowardReplicaHealth(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 2})
	d := dirWith(t, now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {1, 2}})
	p := d.Partitions[1]
	p.Learners = []uint64{3}
	d.Partitions[1] = p

	// The add's first step, on the learner's store: it holds no replica
	// PD has heard of, so the leader's copy needs a placeholder there.
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA {
		t.Fatalf("ops = %v, want one CREATE_REPLICA: two voters and a learner is "+
			"still one voter short", kinds(ops))
	}
}

// The mirror: a learner must not be reported as a voter, or a voter
// operator aimed at it is a no-op the scheduler keeps re-emitting.
func TestHasVoterIgnoresLearners(t *testing.T) {
	p := PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Learners: []uint64{3}}
	if p.HasVoter(3) {
		t.Error("HasVoter reported a learner as a voter")
	}
	if !p.HasLearner(3) {
		t.Error("HasLearner did not report the learner")
	}
	if p.HasLearner(1) {
		t.Error("HasLearner reported a voter as a learner")
	}
}

// Copy must deep-copy Learners, or two directory generations share a
// slice and a membership change rewrites history.
func TestPartitionCopyIsDeepForLearners(t *testing.T) {
	p := PartitionMeta{ID: 1, Voters: []uint64{1}, Learners: []uint64{2}}
	c := p.clone()
	if len(c.Learners) != 1 {
		t.Fatalf("copy has %d learners, want 1", len(c.Learners))
	}
	c.Learners[0] = 99
	if p.Learners[0] != 2 {
		t.Error("Copy shared the Learners slice with the original")
	}
}

// An ADD_LEARNER is done once the learner is in the directory; a stale
// one must age out rather than pinning the partition's operator slot,
// because cluster.ApplyOperator will refuse it forever.
func TestLearnerOperatorsAreDoneWhenTheDirectoryShowsThem(t *testing.T) {
	d := NewDirectory()
	d.Partitions[1] = PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Learners: []uint64{4}, ConfVer: 7,
	}
	add := &rpc.Operator{
		Kind: rpc.Operator_ADD_LEARNER, PartitionId: 1, Target: 4, ConfVer: 7,
	}
	if !operatorDone(add, d) {
		t.Error("ADD_LEARNER not done though the learner is present at the right conf_ver")
	}
	stale := &rpc.Operator{
		Kind: rpc.Operator_ADD_LEARNER, PartitionId: 1, Target: 5, ConfVer: 6,
	}
	if !operatorDone(stale, d) {
		t.Error("a superseded ADD_LEARNER must age out rather than pin the partition")
	}
	pending := &rpc.Operator{
		Kind: rpc.Operator_ADD_LEARNER, PartitionId: 1, Target: 5, ConfVer: 7,
	}
	if operatorDone(pending, d) {
		t.Error("an ADD_LEARNER for an absent learner was reported done")
	}

	rm := &rpc.Operator{
		Kind: rpc.Operator_REMOVE_LEARNER, PartitionId: 1, Target: 5, ConfVer: 7,
	}
	if !operatorDone(rm, d) {
		t.Error("REMOVE_LEARNER not done though the learner is already absent")
	}
}

// The scheduler must not invent learners: where analytics capacity
// belongs is a policy question needing telemetry this does not have, so
// learners are added by an explicit operator only.
func TestTheSchedulerNeverPlansALearner(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{Replicas: 3, MaxOpsPerStore: 4})
	d := dirWith(t, now, []uint64{1, 2, 3, 4, 5}, map[uint32][]uint64{1: {1, 2, 3}})
	for _, k := range kinds(s.Plan(d, now)) {
		if k == rpc.Operator_ADD_LEARNER || k == rpc.Operator_REMOVE_LEARNER {
			t.Errorf("the scheduler planned %v on its own", k)
		}
	}
}

// Partition metadata round-trips through protobuf on every Raft apply, so
// a field the conversion drops is silently lost on the next restart --
// and a learner PD has forgotten is one nothing will ever route analytics
// to again.
func TestLearnersSurviveTheProtobufRoundTrip(t *testing.T) {
	p := PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}, ConfVer: 2,
	}
	got := partitionToPb(p).GetLearners()
	if len(got) != 2 || got[0] != 4 || got[1] != 5 {
		t.Fatalf("learners marshalled to %v, want [4 5]", got)
	}

	// And back, through the apply path a heartbeat takes.
	st := NewState()
	st.putPartitionLocked(partitionToPb(p))
	back := st.dir.Partitions[1].Learners
	if len(back) != 2 || back[0] != 4 || back[1] != 5 {
		t.Errorf("learners round-tripped to %v, want [4 5]", back)
	}
}

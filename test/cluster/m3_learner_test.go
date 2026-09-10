package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

func learnerKey(k uint64) []byte { return kv.VertexPropKey(1, k, 1) }

func putVal(t *testing.T, c *Cluster, pid uint32, k uint64, v string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
		return x.Set(learnerKey(k), []byte(v))
	}); err != nil {
		t.Fatal(err)
	}
}

func readLocal(t *testing.T, c *Cluster, id uint64, pid uint32, k uint64) string {
	t.Helper()
	var out string
	if err := c.Node(id).Read(pid, func(x *kv.Txn) error {
		v, err := x.Get(learnerKey(k))
		if err == nil {
			out = string(v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// A learner receives and applies the log like any replica: that is what
// makes it worth reading from at all.
func TestALearnerAppliesTheLog(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	putVal(t, c, 1, 7, "v")
	Eventually(t, "the learner to apply the write", func() bool {
		return readLocal(t, c, 4, 1, 7) == "v"
	})
}

// The defining property. Kill every voter and the group must lose
// availability rather than elect a non-voter -- a learner that could
// become leader would be a voter with extra steps, and the isolation
// claim would be false.
func TestALearnerNeverBecomesLeader(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	for _, id := range []uint64{1, 2, 3} {
		c.Kill(id)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c.Node(4).IsLeader(1) {
			t.Fatal("a learner became leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Killing a learner must not disturb the voters at all. This is the
// isolation claim stated as its converse: if a learner's absence can
// affect a write, its presence can too.
func TestKillingALearnerDoesNotDisturbTheVoters(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	leader := c.LeaderID(1)
	c.Kill(4)
	putVal(t, c, 1, 8, "still-commits")
	if got := c.LeaderID(1); got != leader {
		t.Errorf("killing a learner moved the leader from %d to %d", leader, got)
	}
}

// A cluster with no learners must behave exactly as before: every
// existing test is the evidence, and this asserts the role reporting
// agrees.
func TestNoLearnersConfiguredIsUnchanged(t *testing.T) {
	c := Start(t, 3, 1)
	putVal(t, c, 1, 9, "v")
	for _, id := range []uint64{1, 2, 3} {
		if c.Node(id).IsLearner(1) {
			t.Errorf("voter %d reported itself a learner", id)
		}
	}
}

// A learner is in the configuration as a learner, not as a voter -- the
// distinction PD's replica-health count depends on.
func TestALearnerIsNotAVoterInTheConfState(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	cs := c.Leader(1).ConfState(1)
	if hasID(cs.GetVoters(), 4) {
		t.Error("the learner appears among the voters")
	}
	if !hasID(cs.GetLearners(), 4) {
		t.Errorf("the learner is absent from the ConfState learners %v", cs.GetLearners())
	}
	if n := len(cs.GetVoters()); n != 3 {
		t.Errorf("%d voters, want 3: a learner must not inflate the count", n)
	}
}

func hasID(s []uint64, v uint64) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// A learner's read barrier goes to the LEADER, not to itself.
//
// This started out as a hand-written RPC on the assumption that a learner
// is not part of the quorum that answers a ReadIndex and so has no path
// of its own. That assumption was wrong: etcd/raft forwards a
// non-leader's MsgReadIndex to the leader, learners included, which is
// exactly the leader-progress check spec §7.4 describes. The RPC was
// deleted rather than shipped alongside the mechanism it duplicated.
//
// What still needs asserting is that the barrier really does depend on
// the leader, because a barrier answered locally would be worthless on an
// async replica. Cutting the learner off from every voter is the proof:
// if it were answering locally it would succeed.
func TestALearnerBarrierDependsOnTheLeader(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	learner := c.Node(4)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := learner.ReadBarrier(ctx, 1); err != nil {
		t.Fatalf("a learner could not take a barrier while the leader was up: %v", err)
	}

	for _, id := range []uint64{1, 2, 3} {
		c.Kill(id)
	}
	cctx, ccancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer ccancel()
	if err := learner.ReadBarrier(cctx, 1); err == nil {
		t.Error("the barrier succeeded with every voter dead; it is being answered locally")
	}
}

// After the barrier, the learner must see what was committed before it.
// That is the whole guarantee: a read behind the barrier is not stale.
func TestAfterABarrierALearnerSeesTheLatestWrite(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	for i := 0; i < 20; i++ {
		putVal(t, c, 1, 100, "v")
	}
	putVal(t, c, 1, 100, "newest")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Node(4).ReadBarrier(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if got := readLocal(t, c, 4, 1, 100); got != "newest" {
		t.Errorf("after the barrier the learner read %q, want \"newest\"", got)
	}
}

// A learner cut off from every voter must refuse rather than serving what
// it happens to hold. A stale answer is worse than an error: the caller
// cannot tell it apart from a fresh one.
func TestACutOffLearnerRefusesRatherThanServingStaleData(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	putVal(t, c, 1, 101, "before")
	Eventually(t, "the learner to apply the write", func() bool {
		return readLocal(t, c, 4, 1, 101) == "before"
	})
	for _, id := range []uint64{1, 2, 3} {
		c.Kill(id)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := c.Node(4).ReadBarrier(ctx, 1); err == nil {
		t.Error("a learner with no reachable leader returned a barrier instead of refusing")
	}
}

// The voter path must keep working, so a caller does not have to know
// which role it is talking to.
func TestReadBarrierStillWorksOnAVoter(t *testing.T) {
	c := Start(t, 3, 1, WithLearners(1))
	putVal(t, c, 1, 102, "v")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Leader(1).ReadBarrier(ctx, 1); err != nil {
		t.Fatal(err)
	}
}

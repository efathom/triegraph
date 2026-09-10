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

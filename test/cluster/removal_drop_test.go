package clustertest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// A replica removed from its partition is dropped: tombstoned, its group
// gone, and a restart does not bring it back. Re-adding it takes a
// CREATE_REPLICA at or above the removal's conf_ver, and the replica is then
// filled by a copy, not by resuming its old log.
func TestARemovedReplicaIsReAddedOnlyByACopy(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, gone, joiner = uint32(1), uint64(3), uint64(4)
	writeN(t, c, pid, 50)
	c.WaitForLeader(t, pid)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(30*time.Second))
	defer cancel()
	if c.LeaderID(pid) == gone {
		leader := c.Leader(pid)
		cv, err := leader.ConfVer(pid)
		if err != nil {
			t.Fatal(err)
		}
		if err := leader.ApplyOperator(ctx, &rpc.Operator{
			Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: pid, Target: 1, ConfVer: cv,
		}); err != nil {
			t.Fatal(err)
		}
		Eventually(t, "leadership to leave node 3", func() bool {
			l := c.LeaderID(pid)
			return l != 0 && l != gone
		})
	}

	leader := c.Leader(pid)
	cv, err := leader.ConfVer(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: pid, Target: gone, ConfVer: cv,
	}); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "node 3 to drop its removed replica", func() bool {
		s, ok, err := c.Node(gone).ReplicaStateForTest(pid)
		return err == nil && ok && s == cluster.ReplicaTombstone && !slices.Contains(c.Node(gone).Partitions(), pid)
	})
	c.Restart(t, gone)
	wantReplicaState(t, c.Node(gone), pid, cluster.ReplicaTombstone)
	if slices.Contains(c.Node(gone).Partitions(), pid) {
		t.Fatal("a restart brought the removed replica back")
	}

	// Below the removal's conf_ver, the order was planned before it, and
	// is stale.
	stale := createReplicaOp(t, c, pid, gone)
	stale.ConfVer--
	err = c.Node(gone).ApplyOperator(ctx, stale)
	if err == nil || !strings.Contains(err.Error(), "was removed here") {
		t.Fatalf("CREATE_REPLICA below the removal's conf_ver: %v, want refused", err)
	}
	// Another member is added by a copy first, so the copy node 3 needs is
	// built under a configuration that includes it, not reused from that
	// add; then the store takes the partition back, empty, and a copy
	// fills it.
	openUnconfigured(t, c, joiner)
	createPlaceholder(t, c, pid, joiner)
	c.AddLearner(t, pid, joiner)
	waitFilled(t, c, pid, joiner)
	createPlaceholder(t, c, pid, gone)
	c.AddLearner(t, pid, gone)
	waitFilled(t, c, pid, gone)
}

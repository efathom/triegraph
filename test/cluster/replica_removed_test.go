package clustertest

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// A replica moved off a node keeps its group (a later re-add resumes from
// its log) but must stop being served there: the drop listeners fire, so
// its delta ring is freed, and it still counts as removed after a restart.
func TestRemovedReplicaIsDroppedAndStaysRemovedAcrossRestart(t *testing.T) {
	c := Start(t, 3, 1)
	pid := c.Partitions()[0]
	const gone = uint64(3)
	c.WaitForLeader(t, pid)
	if c.LeaderID(pid) == gone {
		leader := c.Leader(pid)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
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

	var dropped atomic.Int32
	c.Node(gone).OnPartitionDropped(func(p uint32) {
		if p == pid {
			dropped.Add(1)
		}
	})
	if c.Node(gone).RemovedFrom(pid) {
		t.Fatal("a member reports itself removed")
	}

	leader := c.Leader(pid)
	confVer, err := leader.ConfVer(pid)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := leader.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: pid, Target: gone, ConfVer: confVer,
	}); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "node 3 to apply its own removal", func() bool {
		return c.Node(gone).RemovedFrom(pid) && dropped.Load() > 0
	})
	if !c.Node(gone).Hosts(pid) {
		t.Fatal("the removed replica's group was stopped; a re-add needs it")
	}

	c.Restart(t, gone)
	if !c.Node(gone).RemovedFrom(pid) {
		t.Fatal("after a restart the moved-away replica counts as a member again")
	}
}

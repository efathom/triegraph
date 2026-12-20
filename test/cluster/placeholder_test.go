package clustertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// createReplicaOp is the CREATE_REPLICA PD would send target for pid: the
// partition's range, conf_ver and voters, as its leader holds them.
func createReplicaOp(t *testing.T, c *Cluster, pid uint32, target uint64) *rpc.Operator {
	t.Helper()
	c.WaitForLeader(t, pid)
	leader := c.Leader(pid)
	r, err := leader.Range(pid)
	if err != nil {
		t.Fatal(err)
	}
	confVer, err := leader.ConfVer(pid)
	if err != nil {
		t.Fatal(err)
	}
	voters, err := leader.Voters(pid)
	if err != nil {
		t.Fatal(err)
	}
	return &rpc.Operator{
		Kind: rpc.Operator_CREATE_REPLICA, PartitionId: pid, Target: target,
		ConfVer: confVer, RangeLo: r.Lo, RangeHi: r.Hi, Voters: voters,
	}
}

// createPlaceholder carries out CREATE_REPLICA of pid on node id and
// checks it made a placeholder.
func createPlaceholder(t *testing.T, c *Cluster, pid uint32, id uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
	defer cancel()
	if err := c.Node(id).ApplyOperator(ctx, createReplicaOp(t, c, pid, id)); err != nil {
		t.Fatalf("CREATE_REPLICA(%d) on node %d: %v", pid, id, err)
	}
	wantReplicaState(t, c.Node(id), pid, cluster.ReplicaPlaceholder)
	if !c.Node(id).IsPlaceholder(pid) {
		t.Fatalf("node %d's partition %d does not run as a placeholder", id, pid)
	}
}

func wantReplicaState(t *testing.T, n *cluster.Node, pid uint32, want cluster.ReplicaState) {
	t.Helper()
	got, ok, err := n.ReplicaStateForTest(pid)
	if err != nil || !ok || got != want {
		t.Fatalf("partition %d's record is %v (present %v, %v), want %v", pid, got, ok, err, want)
	}
}

// waitFilled waits for node id's placeholder of pid to be filled by one
// copy and to hold the leader's rows.
func waitFilled(t *testing.T, c *Cluster, pid uint32, id uint64) {
	t.Helper()
	n := c.Node(id)
	Eventually(t, fmt.Sprintf("node %d's placeholder of partition %d to be filled", id, pid), func() bool {
		return !n.IsPlaceholder(pid)
	})
	wantReplicaState(t, n, pid, cluster.ReplicaNormal)
	lead := c.LeaderID(pid)
	testkit.Converge(t, 60*time.Second, []uint64{lead, id}, func(nid uint64) (string, error) {
		d, _, err := digest(c.Node(nid), pid)
		return d, err
	}, "node %d's rows of partition %d to equal the leader's", id, pid)
	if got := n.CopyStats().Installed; got != 1 {
		t.Errorf("node %d installed %d copies, want 1", id, got)
	}
}

// An empty replica PD orders onto a store is filled by a copy of the
// partition, and only then is it a replica like any other.
func TestAPlaceholderIsFilledOnlyByACopy(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, joiner = uint32(1), uint64(4)
	writeN(t, c, pid, 50)
	openUnconfigured(t, c, joiner)

	createPlaceholder(t, c, pid, joiner)
	if got := c.Node(joiner).CopyStats().Installed; got != 0 {
		t.Fatalf("the placeholder installed %d copies before it was added", got)
	}
	c.AddLearner(t, pid, joiner)
	waitFilled(t, c, pid, joiner)
}

// A placeholder made before its partition splits is filled with what the
// partition holds when it is added -- the post-split range and rows -- not
// with the range the order named.
func TestAPlaceholderAcrossASplit(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, child, joiner, cut = uint32(1), uint32(2), uint64(4), uint64(25)
	writeN(t, c, pid, 50)
	openUnconfigured(t, c, joiner)

	createPlaceholder(t, c, pid, joiner)
	c.SplitPartition(t, pid, child, cut)
	c.AddLearner(t, pid, joiner)
	waitFilled(t, c, pid, joiner)

	want, err := c.Leader(pid).Range(pid)
	if err != nil {
		t.Fatal(err)
	}
	if want.Hi != cut {
		t.Fatalf("the leader's range of partition %d is %+v after the split at %d", pid, want, cut)
	}
	got, err := c.Node(joiner).Range(pid)
	if err != nil || got != want {
		t.Errorf("node %d's range of partition %d = %+v (%v), want the leader's %+v", joiner, pid, got, err, want)
	}
}

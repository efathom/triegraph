package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// A node whose configuration names only itself -- and which no other
// node's configuration names -- is reached once PD has its address: nodes
// 1-3 are not reconfigured, and find node 4 in PD's directory, which its
// heartbeat filled in. Node 4 finds them the same way.
func TestANodeMissingFromEveryConfigIsReached(t *testing.T) {
	t.Skip("needs CREATE_REPLICA (Task 5)")
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, joiner = uint32(1), uint64(4)
	writeN(t, c, pid, 50)

	openUnconfigured(t, c, joiner)

	// The placeholder PD's order creates on the target, then the learner
	// the leader adds: the leader reaches node 4 through PD alone.
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
	defer cancel()
	if err := c.Node(joiner).ApplyOperator(ctx, &rpc.Operator{
		// By name until Task 5 adds the constant: the test compiles now.
		Kind:        rpc.Operator_Kind(rpc.Operator_Kind_value["CREATE_REPLICA"]),
		PartitionId: pid, Target: joiner,
	}); err != nil {
		t.Fatalf("CREATE_REPLICA(%d) on node %d: %v", pid, joiner, err)
	}
	c.AddLearner(t, pid, joiner)

	lead := c.LeaderID(pid)
	testkit.Converge(t, 60*time.Second, []uint64{lead, joiner}, func(id uint64) (string, error) {
		d, _, err := digest(c.Node(id), pid)
		return d, err
	}, "node %d's rows of partition %d to equal the leader's", joiner, pid)
}

// openUnconfigured opens node id with a configuration naming only itself
// and hosting nothing, links it to the cluster's PD and adds it to the
// harness. Every other setting is node 1's, so the store mode matches.
func openUnconfigured(t *testing.T, c *Cluster, id uint64) {
	t.Helper()
	addr, lis := reservePort(t)
	cfg := c.cfgs[1]
	cfg.NodeID, cfg.Addr, cfg.Listener = id, addr, lis
	cfg.Peers = map[uint64]string{id: addr}
	cfg.Partitions = map[uint32]cluster.Partition{}
	cfg.RaftDir, cfg.DataDir, cfg.SnapshotDir = t.TempDir(), t.TempDir(), ""
	cfg.RegisterServices = nil
	c.cfgs[id] = cfg
	c.open(t, id)
}

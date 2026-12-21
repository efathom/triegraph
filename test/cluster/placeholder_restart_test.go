package clustertest

import (
	"context"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// A placeholder survives its store's restart as a placeholder -- not
// voting, not started as a replica -- and is then added as a learner and
// filled by a copy like any other.
func TestAPlaceholderRestartedThenFilled(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, joiner = uint32(1), uint64(4)
	writeN(t, c, pid, 50)
	openUnconfigured(t, c, joiner)

	createPlaceholder(t, c, pid, joiner)
	c.Restart(t, joiner)
	wantReplicaState(t, c.Node(joiner), pid, cluster.ReplicaPlaceholder)
	if !c.Node(joiner).IsPlaceholder(pid) {
		t.Fatalf("node %d's partition %d does not run as a placeholder after the restart", joiner, pid)
	}
	c.AddLearner(t, pid, joiner)
	waitFilled(t, c, pid, joiner)
}

// The placeholder's store restarts once its copy's install has begun, the
// install marker set and the record still a placeholder's. Back, it redoes
// the install from the staged copy and is filled.
func TestAPlaceholderRestartedMidInstallIsFilled(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithPD(p))
	const pid, joiner = uint32(1), uint64(4)
	writeN(t, c, pid, 50)
	openUnconfigured(t, c, joiner)
	createPlaceholder(t, c, pid, joiner)

	reached := make(chan struct{})
	var once sync.Once
	c.Configure(joiner, func(cfg *cluster.Config) {
		cfg.InstallBatchHook = func(uint32, int) error {
			once.Do(func() { close(reached) })
			return errKilled
		}
	})
	c.Restart(t, joiner)
	// ADD_LEARNER through the leader. Not c.AddLearner: it waits for the
	// learner's own configuration, which only the install brings.
	leader := c.Leader(pid)
	confVer, err := leader.ConfVer(pid)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
	defer cancel()
	if err := leader.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_LEARNER, PartitionId: pid, Target: joiner, ConfVer: confVer,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reached:
	case <-time.After(testkit.Scale(60 * time.Second)):
		t.Fatal("the copy's install never began")
	}
	c.Kill(joiner)
	c.Configure(joiner, func(cfg *cluster.Config) { cfg.InstallBatchHook = nil })
	c.Restart(t, joiner)
	waitFilled(t, c, pid, joiner)
}

package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// A managed replica that fell behind the log must catch up by snapshot
// and end up byte-for-byte identical INCLUDING its version history.
//
// This is the hole #40 left. Snapshot install did DropPrefix + ApplyOps,
// both of which a managed store refused, so a managed replica that fell
// far enough behind could never rejoin. And a snapshot carrying only
// latest values would not be enough even if it installed: the replica
// would answer a read at an old timestamp differently from its peers,
// which is the one thing managed mode exists to prevent.
func TestALaggingManagedReplicaCatchesUpBySnapshotWithItsHistory(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore())
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// A key rewritten several times, so the history has depth. The
	// timestamps a read must reproduce are captured as they are issued.
	key := kv.VertexPropKey(1, 5, 1)
	var stamps []uint64
	for i := 0; i < 5; i++ {
		ts, err := c.Leader(1).CommitTSForTest(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		stamps = append(stamps, ts)
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set(key, []byte{byte('a' + i)})
		}); err != nil {
			t.Fatal(err)
		}
	}
	Eventually(t, "initial convergence", func() bool { return converged(t, c, 1) })

	leader := c.LeaderID(1)
	var victim uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leader {
			victim = id
			break
		}
	}
	victimAt := c.AppliedIndex(t, victim, 1)
	c.Kill(victim)

	writeN(t, c, 1, 300)
	Eventually(t, "the leader's log to be compacted past the victim", func() bool {
		return c.FirstIndex(t, c.LeaderID(1), 1) > victimAt+1
	})

	c.Restart(t, victim)
	Eventually(t, "the lagging replica to catch up", func() bool {
		return len(c.Nodes()) == 3 && converged(t, c, 1)
	})

	// The version history survived: a read at each historical timestamp
	// on the caught-up replica returns what the leader returns.
	for i, ts := range stamps {
		// A read at stamps[i] sees the write BEFORE it (writes land after
		// their timestamp was taken), i.e. value 'a'+i-1, or nothing for i=0.
		var onLeader, onVictim []byte
		_ = c.Leader(1).ReadAt(ts, 1, func(x *kv.Txn) error {
			v, _ := x.Get(key)
			onLeader = append([]byte(nil), v...)
			return nil
		})
		_ = c.Node(victim).ReadAt(ts, 1, func(x *kv.Txn) error {
			v, _ := x.Get(key)
			onVictim = append([]byte(nil), v...)
			return nil
		})
		if string(onLeader) != string(onVictim) {
			t.Errorf("at stamp %d (ts %d): leader reads %q, caught-up replica reads %q",
				i, ts, onLeader, onVictim)
		}
	}
}

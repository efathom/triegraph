package clustertest

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
)

// dump returns every key/value a node holds for a partition.
func dump(t *testing.T, n *cluster.Node, pid uint32) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	if err := n.Read(pid, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionPrefix(pid), func(k, v []byte) error {
			out[string(k)] = append([]byte(nil), v...)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// sameBytes compares two dumps key by key and reports the first divergence
// in full. "maps differ" is not an actionable failure for a consensus bug.
func sameBytes(t *testing.T, what string, a, b map[string][]byte) {
	t.Helper()
	for k, av := range a {
		bv, ok := b[k]
		if !ok {
			t.Fatalf("%s: key %x is missing", what, k)
		}
		if !bytes.Equal(av, bv) {
			t.Fatalf("%s: key %x = %x vs %x", what, k, av, bv)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			t.Fatalf("%s: extra key %x", what, k)
		}
	}
}

// writeN performs n writes against whichever node currently leads.
//
// Each write gets its own deadline rather than sharing one budget across the
// batch: a 300-write batch that shares a 30s context fails on write 250
// because of how long writes 0..249 took, which reports a timeout at the
// wrong place and hides what actually slowed down.
func writeN(t *testing.T, c *Cluster, pid uint32, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		leader := c.Leader(pid)
		if leader == nil {
			c.WaitForLeader(t, pid)
			leader = c.Leader(pid)
		}
		cx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := leader.Write(cx, pid, func(x *kv.Txn) error {
			vid, err := x.NextVertexID(pid)
			if err != nil {
				return err
			}
			if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
				return err
			}
			return x.Set(append(kv.PartitionPrefix(pid), byte(0xF0), byte(i)),
				[]byte(fmt.Sprintf("write-%d", i)))
		})
		cancel()
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
}

// converged reports whether every live node holds the leader's bytes.
func converged(t *testing.T, c *Cluster, pid uint32) bool {
	t.Helper()
	nodes := c.Nodes()
	if len(nodes) < 2 {
		return true
	}
	want := dump(t, nodes[0], pid)
	for _, n := range nodes[1:] {
		got := dump(t, n, pid)
		if len(got) != len(want) {
			return false
		}
		for k, wv := range want {
			if !bytes.Equal(got[k], wv) {
				return false
			}
		}
	}
	return true
}

// GATE (a): a write acknowledged by the leader reaches every follower.
func TestWriteReachesEveryFollower(t *testing.T) {
	c := Start(t, 3, 1)
	writeN(t, c, 1, 25)

	Eventually(t, "all three replicas to converge", func() bool {
		return converged(t, c, 1)
	})

	leader := c.Leader(1)
	want := dump(t, leader, 1)
	if len(want) == 0 {
		t.Fatal("the leader holds nothing; the writes did not land")
	}
	for _, n := range c.Nodes() {
		sameBytes(t, "follower vs leader", want, dump(t, n, 1))
	}
}

// GATE (b): the leader goes away, comes back, and every replica still holds
// identical bytes.
//
// Kill closes the stores rather than sending a signal, so this proves
// restart and LOG REPLAY. It does not prove survival of an unflushed page
// cache — that is M2-8, in plan 4.
func TestReplicasConvergeAfterALeaderRestart(t *testing.T) {
	c := Start(t, 3, 1)
	writeN(t, c, 1, 20)
	Eventually(t, "initial convergence", func() bool { return converged(t, c, 1) })

	old := c.LeaderID(1)
	if old == 0 {
		t.Fatal("no leader to restart")
	}
	c.Kill(old)

	// The survivors must elect among themselves and keep accepting writes.
	Eventually(t, "a new leader among the survivors", func() bool {
		id := c.LeaderID(1)
		return id != 0 && id != old
	})
	writeN(t, c, 1, 10)

	c.Restart(t, old)
	Eventually(t, "the restarted node to catch up", func() bool {
		return len(c.Nodes()) == 3 && converged(t, c, 1)
	})

	nodes := c.Nodes()
	want := dump(t, nodes[0], 1)
	for _, n := range nodes[1:] {
		sameBytes(t, "after leader restart", want, dump(t, n, 1))
	}
}

// GATE (c): the log truncates, and a node that was down across the
// truncation catches up by SNAPSHOT rather than by entries.
//
// The distinction is the whole point of snapshotting: if the follower could
// still be served from the log, this test would pass without a snapshot ever
// being taken and would prove nothing.
func TestALaggingNodeCatchesUpBySnapshot(t *testing.T) {
	c := Start(t, 3, 1)
	writeN(t, c, 1, 10)
	Eventually(t, "initial convergence", func() bool { return converged(t, c, 1) })

	// Take down a follower, not the leader.
	leader := c.LeaderID(1)
	var victim uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leader {
			victim = id
			break
		}
	}
	// Where the victim stopped. Everything after this is what it will have
	// to be caught up on.
	victimAt := c.AppliedIndex(t, victim, 1)
	if victimAt == 0 {
		t.Fatal("the victim applied nothing before being killed")
	}
	c.Kill(victim)

	// Write far past the snapshot threshold (the harness sets it to 64) so
	// the survivors snapshot and compact well beyond where the victim
	// stopped.
	writeN(t, c, 1, 300)
	Eventually(t, "survivors to converge", func() bool { return converged(t, c, 1) })

	// This is the assertion that makes the test mean what it claims. Once
	// the leader's first RETAINED index is past where the victim stopped,
	// the entries the victim needs no longer exist anywhere — so the only
	// way it can catch up is a snapshot. Without this the test would pass
	// on an ordinary log-replay catch-up and prove nothing about Task 14.
	Eventually(t, "the leader's log to be compacted past the victim", func() bool {
		return c.FirstIndex(t, c.LeaderID(1), 1) > victimAt+1
	})
	t.Logf("victim stopped at applied index %d; leader's first retained index is now %d",
		victimAt, c.FirstIndex(t, c.LeaderID(1), 1))

	c.Restart(t, victim)
	Eventually(t, "the lagging node to catch up", func() bool {
		return len(c.Nodes()) == 3 && converged(t, c, 1)
	})

	want := dump(t, c.Leader(1), 1)
	sameBytes(t, "after snapshot catch-up", want, dump(t, c.Node(victim), 1))
}

// GATE (d) is `make ci`, which is not expressible as a Go test.

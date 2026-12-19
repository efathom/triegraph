package clustertest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
	"triegraph/internal/testkit"
)

// writeMany puts n rows in partition 1 through its leader, 16 at a time.
//
// Each write goes to whichever node leads when it is tried, and is tried
// again on the next leader if it meets an election (raft dropping it for
// want of a leader, or its deadline passing mid-election): with 16 writers
// and copies in flight on a loaded -race runner, leadership can move in
// the middle of a batch. Setting row-i again is harmless.
func writeMany(t *testing.T, c *Cluster, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(2*time.Minute))
	defer cancel()
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < n; i += 16 {
				key := kv.DataKey(1, fmt.Appendf(nil, "row-%d", i), 1)
				if err := retryOnLeader(ctx, c, 1, func(x *kv.Txn) error { return x.Set(key, []byte("v")) }); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

// oneDown starts three nodes with production's snapshot settings and a fast
// log GC, and takes a follower of partition 1 down while it takes more
// writes than the log keeps. It returns the follower and the leader.
func oneDown(t *testing.T) (c *Cluster, down, leader uint64) {
	t.Helper()
	c = Start(t, 3, 1, WithProductionSnapshots(), WithGCInterval(50*time.Millisecond))
	leader = c.LeaderID(1)
	down = leader%3 + 1
	c.Kill(down)
	writeMany(t, c, 1600)
	time.Sleep(500 * time.Millisecond) // several GC passes
	return c, down, leader
}

// A replica down for longer than the log GC keeps entries catches up when it
// comes back. Nothing here reaches raft's 8192-entry snapshot threshold, so
// what it needs must still be in the log: the GC loop used to cut it to 1024
// entries whether or not there was a snapshot to send instead, and the
// replica then applied nothing more for good.
func TestAReplicaDownPastTheLogWindowCatchesUp(t *testing.T) {
	c, down, _ := oneDown(t)
	c.Restart(t, down)
	Eventually(t, "the replica to catch up", func() bool { return converged(t, c, 1) })
}

// The same with the others restarted in between: what the log must keep is
// decided from what is on disk.
func TestAReplicaDownPastTheLogWindowCatchesUpAfterARestart(t *testing.T) {
	c, down, _ := oneDown(t)
	for id := uint64(1); id <= 3; id++ {
		if id != down {
			c.Kill(id)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		if id != down {
			c.Restart(t, id)
		}
	}
	c.WaitForLeader(t, 1)
	time.Sleep(500 * time.Millisecond)
	c.Restart(t, down)
	Eventually(t, "the replica to catch up", func() bool { return converged(t, c, 1) })
}

// A log the GC loop of an earlier version truncated past any snapshot heals:
// the group takes a snapshot as soon as it runs, and the replica stuck
// behind the truncation is sent it.
func TestALogTruncatedWithoutASnapshotHeals(t *testing.T) {
	c, down, _ := oneDown(t)
	for id := uint64(1); id <= 3; id++ {
		if id == down {
			continue
		}
		at := c.AppliedIndex(t, id, 1)
		c.Kill(id)
		db, err := raftdb.Open(c.cfgs[id].RaftDir)
		if err != nil {
			t.Fatal(err)
		}
		st, err := db.Storage(1)
		if err != nil {
			t.Fatal(err)
		}
		if st.SnapshotIndex() != 0 {
			t.Fatalf("node %d has a snapshot at %d; the test wants none", id, st.SnapshotIndex())
		}
		if err := st.Compact(at); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		c.Restart(t, id)
	}
	Eventually(t, "the replica to catch up", func() bool { return converged(t, c, 1) })
}

// A partition far larger than the old 32 MiB snapshot limit keeps every
// replica's log short while a follower is down and while it is caught up
// by a copy, and no raftdb snapshot record holds its rows. This replaces
// TestAPartitionTooBigToSnapshotKeepsItsLogBounded, which proved the same
// for a partition too big to snapshot at all; there is no such partition
// now.
func TestALargePartitionKeepsItsLogBoundedWhileAFollowerCatchesUp(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore(), WithSnapshotSizes(copyChunk, copyBatch),
		WithGCInterval(50*time.Millisecond))
	// The harness keeps 8 entries; the bound leaves room for what applies
	// between two truncation passes under -race.
	const bound = 256
	logsShort := func(what string) {
		t.Helper()
		waitFor(t, time.Minute, what, func() bool {
			for _, n := range c.Nodes() {
				entries, _, size, err := n.RaftLogForTest(1)
				if err != nil {
					t.Fatal(err)
				}
				if size > 1024 {
					t.Fatalf("node %d's raftdb snapshot record is %d bytes: it holds rows", n.ID(), size)
				}
				if entries > bound {
					return false
				}
			}
			return true
		})
	}
	victim := behindTheLog(t, c)
	writeMany(t, c, 3000)
	logsShort("the live replicas' logs to be truncated with a follower down")
	c.Restart(t, victim)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
	if !counted(func() bool { return c.CopyStats(victim).Installed > 0 }) {
		t.Error("the follower caught up without a copy")
	}
	logsShort("every log to be truncated after the catch-up")
	writeMany(t, c, 100)
	waitConverged(t, c, 1, []uint64{1, 2, 3})
}

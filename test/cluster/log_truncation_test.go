package clustertest

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
)

// writeMany puts n rows in partition 1 through node's log.
func writeMany(t *testing.T, c *Cluster, id uint64, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < n; i += 16 {
				key := kv.DataKey(1, fmt.Appendf(nil, "row-%d", i), 1)
				if err := c.Node(id).Write(ctx, 1, func(x *kv.Txn) error { return x.Set(key, []byte("v")) }); err != nil {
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
	writeMany(t, c, leader, 1600)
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

// A partition too big to snapshot is not dumped and kept in memory: it
// records no snapshot, its log is still truncated, and it keeps serving.
func TestAPartitionTooBigToSnapshotKeepsItsLogBounded(t *testing.T) {
	c := Start(t, 3, 1, WithMaxSnapshotBytes(4096), WithGCInterval(50*time.Millisecond))
	leader := c.LeaderID(1)
	writeMany(t, c, leader, 3000)
	// Not a race against the clock under -race: first every replica has
	// what the leader applied, and only then is the log expected short.
	caughtUp(t, c, leader)
	eventuallyWithin(t, time.Minute, "every log to be truncated", func() bool {
		for _, n := range c.Nodes() {
			entries, _, _, err := n.RaftLogForTest(1)
			if err != nil {
				t.Fatal(err)
			}
			if entries > 1024+256 {
				return false
			}
		}
		return true
	})
	for _, n := range c.Nodes() {
		if _, idx, size, err := n.RaftLogForTest(1); err != nil || size > 4096 {
			t.Errorf("node %d recorded a snapshot at %d of %d bytes over a 4096-byte limit (%v)", n.ID(), idx, size, err)
		}
	}
	writeMany(t, c, leader, 100)
	caughtUp(t, c, leader)
	Eventually(t, "the replicas to converge", func() bool { return convergedBetweenGCs(t, c, 1) })
}

// caughtUp waits for every replica of partition 1 to apply what the
// leader had applied when it was called.
func caughtUp(t *testing.T, c *Cluster, leader uint64) {
	t.Helper()
	want := c.AppliedIndex(t, leader, 1)
	eventuallyWithin(t, time.Minute, "every replica to apply what the leader has", func() bool {
		for _, n := range c.Nodes() {
			if c.AppliedIndex(t, n.ID(), 1) < want {
				return false
			}
		}
		return true
	})
}

// eventuallyWithin is Eventually with its own deadline.
func eventuallyWithin(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// convergedBetweenGCs is converged, but blind to the two keys every MVCC
// GC round moves: the applied index and the GC safe point. WithGCInterval
// sets that round's interval too, and at 50 ms a round lands between the
// replicas' dumps under -race, so the replicas never look identical though
// none is behind on anything else.
func convergedBetweenGCs(t *testing.T, c *Cluster, pid uint32) bool {
	t.Helper()
	moving := map[string]bool{string(kv.AppliedIndexKey(pid)): true, string(kv.TxnGCSafePointKey(pid)): true}
	nodes := c.Nodes()
	want := dump(t, nodes[0], pid)
	for _, n := range nodes[1:] {
		got := dump(t, n, pid)
		if len(got) != len(want) {
			return false
		}
		for k, wv := range want {
			if !moving[k] && !bytes.Equal(got[k], wv) {
				return false
			}
		}
	}
	return true
}

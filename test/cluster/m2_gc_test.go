package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// GC is a replicated command, and this is why: every replica must reclaim
// the same versions at the same log index, or they stop being
// byte-for-byte identical. Run locally on a timer they would drift.
func TestGCLeavesReplicasByteForByteIdentical(t *testing.T) {
	c := Start(t, 3, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Leader(1)
	key := []byte("gc-key")

	// A history: four committed versions of one key.
	for i, commit := range []uint64{10, 20, 30, 40} {
		start := commit - 1
		val := []byte{byte('a' + i)}
		if err := leader.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.Set(kv.DataKey(1, key, start), val); err != nil {
				return err
			}
			return x.Set(kv.WriteKey(1, key, commit),
				txn.WriteRecord{Kind: txn.KindPut, StartTS: start}.Encode())
		}); err != nil {
			t.Fatal(err)
		}
	}
	Eventually(t, "the history to replicate", func() bool { return converged(t, c, 1) })

	if err := leader.ProposeGC(ctx, 1, 25); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "GC to apply everywhere", func() bool {
		for _, n := range c.Nodes() {
			if sp, err := n.GCSafePoint(1); err != nil || sp != 25 {
				return false
			}
		}
		return true
	})
	if !converged(t, c, 1) {
		t.Fatal("replicas diverged after GC")
	}

	// Every replica: v10 gone, v20 (the newest at or below 25) kept, a
	// read at 25 answers v20, and a read at 15 is refused.
	for _, n := range c.Nodes() {
		var at25 []byte
		var at15Err error
		if err := n.Read(1, func(x *kv.Txn) error {
			v, _, err := txn.Get(x, 1, key, 25)
			if err != nil {
				return err
			}
			at25 = v
			_, _, at15Err = txn.Get(x, 1, key, 15)
			return nil
		}); err != nil {
			t.Fatalf("node %d: %v", n.ID(), err)
		}
		if string(at25) != "b" {
			t.Errorf("node %d read %q at 25, want b (the newest version at or below the safe point)",
				n.ID(), at25)
		}
		if !errors.Is(at15Err, txn.ErrSnapshotTooOld) {
			t.Errorf("node %d read at 15 returned %v, want ErrSnapshotTooOld", n.ID(), at15Err)
		}
	}
}

// A replica that was DOWN during GC must reach the same state on
// catch-up, whether by log replay or by snapshot -- otherwise a restarted
// node holds versions its peers reclaimed, and answers a read at an old
// timestamp that they would refuse.
func TestARestartedReplicaCatchesUpOnGC(t *testing.T) {
	c := Start(t, 3, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Leader(1)
	key := []byte("gc-key")
	for _, commit := range []uint64{10, 20, 30} {
		if err := leader.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.Set(kv.DataKey(1, key, commit-1), []byte("v")); err != nil {
				return err
			}
			return x.Set(kv.WriteKey(1, key, commit),
				txn.WriteRecord{Kind: txn.KindPut, StartTS: commit - 1}.Encode())
		}); err != nil {
			t.Fatal(err)
		}
	}
	Eventually(t, "the history to replicate", func() bool { return converged(t, c, 1) })

	var follower uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != c.LeaderID(1) {
			follower = id
			break
		}
	}
	c.Kill(follower)
	if err := c.Leader(1).ProposeGC(ctx, 1, 25); err != nil {
		t.Fatal(err)
	}
	c.Restart(t, follower)
	Eventually(t, "the restarted replica to catch up", func() bool {
		sp, err := c.Node(follower).GCSafePoint(1)
		return err == nil && sp == 25 && converged(t, c, 1)
	})
}

// GC on one node waits for what the others hold: node 1 asks node 2 about
// partition 2, which it does not host, and gets no answer once it is down.
func TestGCAsksPartitionsHostedElsewhere(t *testing.T) {
	w := startWriteCluster(t)
	n := w.c.Node(1)
	if n.Hosts(2) {
		t.Fatal("partition 2 is meant to be hosted elsewhere")
	}
	ts, err := n.CommitTSForTest(testCtx(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(testCtx(t), 20*time.Second)
	defer cancel()
	if err := n.DecisionsSettledForTest(ctx, ts); err != nil {
		t.Errorf("with every partition idle: %v", err)
	}
	w.c.Kill(2)
	ctx, cancel = context.WithTimeout(testCtx(t), 5*time.Second)
	defer cancel()
	if err := n.DecisionsSettledForTest(ctx, ts); err == nil {
		t.Error("partition 2 is out of reach, and its locks are said to need nothing")
	}
}

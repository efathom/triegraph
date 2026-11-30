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

// A managed cluster splits, the replicas of BOTH resulting partitions
// converge byte-for-byte, and the moved rows keep their history: a read
// at an old timestamp on the new partition returns what it would have on
// the old one. A split that moved latest values only would pass the
// convergence check and fail this.
func TestAManagedSplitMovesRowsWithTheirHistory(t *testing.T) {
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, 1, WithManagedStore(), WithPD(p))

	// A key ABOVE the cut, rewritten so it has history, with a timestamp
	// captured between versions.
	const cut = 1 << 62
	key := kv.VertexPropKey(1, cut+7, 1)
	write := func(v string) {
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set(key, []byte(v))
		}); err != nil {
			t.Fatal(err)
		}
	}
	write("old")
	between, err := c.Leader(1).CommitTSForTest(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	write("new")
	Eventually(t, "convergence", func() bool { return converged(t, c, 1) })

	c.SplitPartition(t, 1, 2, cut)
	c.WaitForLeader(t, 2)
	for _, pid := range []uint32{1, 2} {
		pid := pid
		Eventually(t, "replicas to agree after the split", func() bool { return converged(t, c, pid) })
	}

	// The row now lives under partition 2, with BOTH its versions.
	moved := kv.VertexPropKey(2, cut+7, 1)
	var atBetween, atLatest []byte
	if err := c.Leader(2).ReadAt(between, 2, func(x *kv.Txn) error {
		v, _ := x.Get(moved)
		atBetween = append([]byte(nil), v...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Leader(2).Read(2, func(x *kv.Txn) error {
		v, _ := x.Get(moved)
		atLatest = append([]byte(nil), v...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(atBetween) != "old" {
		t.Errorf("moved row at the between-timestamp reads %q, want \"old\": history was lost in the split", atBetween)
	}
	if string(atLatest) != "new" {
		t.Errorf("moved row at latest reads %q, want \"new\"", atLatest)
	}
}

// And a managed merge, which is the inverse move plus a physical drop of
// the donor. The donor is gone from the directory, so nothing routes to
// it; dropping it physically is fine and dropping it versioned would
// only defer the same outcome to GC.
func TestAManagedMergeMovesRowsWithTheirHistory(t *testing.T) {
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, 1, WithManagedStore(), WithPD(p))

	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)
	c.WaitForLeader(t, 2)
	key := kv.VertexPropKey(2, cut+7, 1)
	write := func(v string) {
		if err := c.Leader(2).Write(ctx, 2, func(x *kv.Txn) error {
			return x.Set(key, []byte(v))
		}); err != nil {
			t.Fatal(err)
		}
	}
	write("old")
	between, err := c.Leader(2).CommitTSForTest(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	write("new")
	Eventually(t, "convergence", func() bool { return converged(t, c, 2) })

	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "replicas to agree after the merge", func() bool { return converged(t, c, 1) })

	merged := kv.VertexPropKey(1, cut+7, 1)
	var atBetween []byte
	if err := c.Leader(1).ReadAt(between, 1, func(x *kv.Txn) error {
		v, _ := x.Get(merged)
		atBetween = append([]byte(nil), v...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(atBetween) != "old" {
		t.Errorf("merged row at the between-timestamp reads %q, want \"old\": history was lost in the merge", atBetween)
	}
}

// A replica caught up by a Raft snapshot takes writes again: a write
// proposed THROUGH it (a follower forwards the proposal and waits for its
// own apply) commits. The continual-training gate hung a writer for its
// whole budget on exactly this, once node 2 had installed a snapshot of
// partition 1 after a restart: every write through it timed out.
func TestAReplicaCaughtUpBySnapshotTakesWrites(t *testing.T) {
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, 1, WithManagedStore(), WithPD(p))
	writeN(t, c, 1, 20)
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
	// Writes keep landing while it restarts and installs, as they do in
	// the gate: the install races appends the leader is still sending.
	stop := make(chan struct{})
	done := make(chan struct{})
	leaderNode := c.Node(c.LeaderID(1))
	go func() {
		defer close(done)
		lo := ShardBounds(0, 1).Lo
		for i := uint64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
			_ = leaderNode.Write(wctx, 1, func(x *kv.Txn) error {
				return x.Set(kv.VertexPropKey(1, lo+2_000_000+i%500, 1), []byte("during"))
			})
			wcancel()
		}
	}()
	c.Restart(t, victim)
	time.Sleep(2 * time.Second)
	close(stop)
	<-done
	// Generous: under -race on a small runner a snapshot round takes
	// seconds, and the deterministic version of this is raftx's
	// TestASnapshotOvertakenByCompactionBeforeItsAckIsResent.
	deadline := time.Now().Add(90 * time.Second)
	for len(c.Nodes()) != 3 || !converged(t, c, 1) {
		if time.Now().After(deadline) {
			for _, n := range c.Nodes() {
				l, _ := n.NewestAppliedTS(1)
				t.Logf("node %d: applied %d, first %d, L %d, leader %d", n.ID(), c.AppliedIndex(t, n.ID(), 1),
					c.FirstIndex(t, n.ID(), 1), l, n.LeaderID(1))
			}
			t.Fatal("the lagging replica never caught up")
		}
		time.Sleep(20 * time.Millisecond)
	}
	lo := ShardBounds(0, 1).Lo
	for i := uint64(0); i < 5; i++ {
		vid := lo + 1_000_000 + i
		wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
		err := c.Node(victim).Write(wctx, 1, func(x *kv.Txn) error {
			return x.Set(kv.VertexPropKey(1, vid, 1), []byte("after the install"))
		})
		wcancel()
		if err != nil {
			l, _ := c.Node(victim).NewestAppliedTS(1)
			t.Fatalf("write %d through node %d after its snapshot install: %v (applied %d, leader %d, L %d)",
				i, victim, err, c.AppliedIndex(t, victim, 1), c.AppliedIndex(t, c.LeaderID(1), 1), l)
		}
	}
}

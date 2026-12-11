package cluster

import (
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// A transaction that deletes on partition 1 and writes on partition 2
// commits, and its coordinator dies before the second commit. GC must not
// reclaim the decision -- a delete's record goes as soon as the safe point
// passes it -- while partition 2's lock still needs it: the lock would be
// resolved as rolled back, and half of an acknowledged commit lost.
func committedWithALockLeft(t *testing.T, ttl uint64) (n *Node, primary, secondary []byte, start, commitTS uint64) {
	t.Helper()
	n = twoManagedPartitions(t, 10, 60)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	primary, secondary = kv.VertexStubKey(1, 10), kv.VertexStubKey(2, 60)
	start = mint(t, n, 1)
	del := []txn.Mutation{{Key: primary, Kind: txn.KindDelete}}
	if err := r.DirectPrewrite(ctx, 1, del, nil, nil, nil, nil, primary, start, ttl); err != nil {
		t.Fatal(err)
	}
	if err := r.DirectPrewrite(ctx, 2, putMut(secondary, "v"), nil, nil, nil, nil, primary, start, ttl); err != nil {
		t.Fatal(err)
	}
	commitTS = mint(t, n, 1)
	if err := r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatal(err)
	}
	return n, primary, secondary, start, commitTS
}

func TestGCKeepsADecisionALockStillNeeds(t *testing.T) {
	n, primary, _, start, commitTS := committedWithALockLeft(t, 0)
	// Partition 2 is out of action, its lock with it.
	g, err := n.group(2)
	if err != nil {
		t.Fatal(err)
	}
	g.Stop()
	n.gcRound(commitTS+1, 500*time.Millisecond)
	if sp, err := n.GCSafePoint(1); err != nil || sp != 0 {
		t.Errorf("GC ran to %d (%v) while partition 2's lock needs partition 1's decision", sp, err)
	}
	if st, ts, err := n.primaryStatus(1, primary, start); err != nil || st != txn.StatusCommitted || ts != commitTS {
		t.Errorf("the decision reads %v at %d, %v; want committed at %d", st, ts, err, commitTS)
	}
}

func TestGCRunsOnceTheLocksAreResolved(t *testing.T) {
	n, _, secondary, start, commitTS := committedWithALockLeft(t, 0)
	r := &TxnRouter{Node: n}
	if err := r.DirectCommit(directCtx(t), 2, [][]byte{secondary}, false, start, commitTS); err != nil {
		t.Fatal(err)
	}
	n.gcRound(commitTS+1, 5*time.Second)
	if sp, err := n.GCSafePoint(1); err != nil || sp != commitTS+1 {
		t.Errorf("GC ran to %d (%v), want %d: every lock can be resolved", sp, err, commitTS+1)
	}
	if !presentAt(t, n, 2, commitTS, secondary) {
		t.Error("the committed transaction's other half is lost")
	}
}

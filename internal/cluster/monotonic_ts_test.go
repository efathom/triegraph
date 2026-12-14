package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// Per partition, store timestamps are strictly increasing in log order:
// a command stamped at or below the newest timestamp the partition has
// applied is refused at apply, on every replica alike, and lands nothing.
// See §5.0 of the m4-6b design for why the delta stream and snapshot
// reads both depend on it.

// openManagedNodeAt is openManagedNode over directories the caller owns,
// so a test can close the node and reopen the same stores.
func openManagedNodeAt(t *testing.T, raftDir, dataDir string) *Node {
	t.Helper()
	n, err := Open(Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		RaftDir: raftDir, DataDir: dataDir, TickMS: 5, ManagedStore: StoreMode(true),
		Partitions: map[uint32]Partition{1: {Voters: []uint64{1}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })
	return n
}

func writeAt(n *Node, index, ts uint64, vid uint64) error {
	return n.applyWrite(1, index, &rpc.WriteBatch{
		Pid: 1, CommitTs: ts,
		Ops: []*rpc.Op{{Key: kv.VertexStubKey(1, vid), Val: []byte("v")}},
	})
}

func keyPresent(t *testing.T, n *Node, key []byte) bool {
	t.Helper()
	var found bool
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func newestTS(t *testing.T, n *Node, pid uint32) uint64 {
	t.Helper()
	l, err := n.NewestAppliedTS(pid)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestAWriteAtOrBelowTheNewestTimestampIsRejected(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatalf("the first write at ts 100 was refused: %v", err)
	}
	if err := writeAt(n, 2, 100, 2); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("a write at ts 100 over L=100 = %v, want ErrStaleTimestamp", err)
	}
	if err := writeAt(n, 3, 99, 3); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("a write at ts 99 over L=100 = %v, want ErrStaleTimestamp", err)
	}
	if keyPresent(t, n, kv.VertexStubKey(1, 3)) {
		t.Error("the stale write at index 3 landed its row")
	}
	if got := newestTS(t, n, 1); got != 100 {
		t.Errorf("NewestAppliedTS = %d, want 100", got)
	}
	if got, err := n.readAppliedIndex(1); err != nil || got != 1 {
		t.Errorf("readAppliedIndex = %d, %v; want 1: a stale rejection records nothing", got, err)
	}
}

func TestAppliedStateCarriesTheNewestTimestampAcrossReopen(t *testing.T) {
	raftDir, dataDir := t.TempDir(), t.TempDir()
	n := openManagedNodeAt(t, raftDir, dataDir)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	if err := writeAt(n, 2, 205, 2); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openManagedNodeAt(t, raftDir, dataDir)
	if got := newestTS(t, n, 1); got != 205 {
		t.Errorf("after reopen NewestAppliedTS = %d, want 205", got)
	}
}

func TestAnEightByteAppliedStateReadsAsNoTimestamp(t *testing.T) {
	n := openManagedNode(t)
	// The pre-m4-6b value: the index alone.
	if err := n.data.ApplyOpsAt(50, []kv.Op{{
		Key: kv.AppliedIndexKey(1), Val: binary.BigEndian.AppendUint64(nil, 1),
	}}); err != nil {
		t.Fatal(err)
	}
	// Through the store, not the L cached at open.
	n.forgetNewestTS(1)
	if got, err := n.readAppliedIndex(1); err != nil || got != 1 {
		t.Fatalf("readAppliedIndex over a legacy value = %d, %v; want 1", got, err)
	}
	if got := newestTS(t, n, 1); got != 0 {
		t.Errorf("NewestAppliedTS over a legacy value = %d, want 0", got)
	}
	if err := writeAt(n, 2, 1, 1); err != nil {
		t.Errorf("a write at ts 1 over a legacy applied state was refused: %v", err)
	}
}

func TestAStaleRejectionAtTheTailReplaysAsARejection(t *testing.T) {
	raftDir, dataDir := t.TempDir(), t.TempDir()
	n := openManagedNodeAt(t, raftDir, dataDir)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	if err := writeAt(n, 2, 50, 2); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("ts 50 over L=100 = %v, want ErrStaleTimestamp", err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openManagedNodeAt(t, raftDir, dataDir)
	// The replay a restart makes of the tail entry: the same verdict.
	if err := writeAt(n, 2, 50, 2); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("the replayed stale entry = %v, want ErrStaleTimestamp again", err)
	}
	if got, err := n.readAppliedIndex(1); err != nil || got != 1 {
		t.Errorf("applied index = %d, %v; want 1", got, err)
	}
	if got := newestTS(t, n, 1); got != 100 {
		t.Errorf("NewestAppliedTS = %d, want 100", got)
	}
}

func TestTheRuleCoversEveryTimestampedCommand(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	const stale = 90
	key := kv.VertexStubKey(1, 60)
	pw := txn.PrewriteCommand(1, []txn.Mutation{{Key: key, Value: []byte("v"), Kind: txn.KindPut}}, key, 80, 60_000)
	pw.StoreTs = stale

	cases := []struct {
		name  string
		apply func(index uint64) error
	}{
		{"txn step", func(i uint64) error { return n.applyTxn(1, i, pw) }},
		{"seal", func(i uint64) error { return n.applySeal(1, i, &rpc.SealCommand{StoreTs: stale}) }},
		{"gc", func(i uint64) error {
			return n.applyGC(1, i, &rpc.GCCommand{Pid: 1, SafePoint: 70, CommitTs: stale})
		}},
		{"split", func(i uint64) error {
			return n.applySplit(1, i, &rpc.SplitCommand{NewPid: 2, SplitAt: 40, StoreTs: stale})
		}},
		{"merge", func(i uint64) error {
			return n.applyMerge(1, i, &rpc.MergeCommand{FromPid: 2, SealIndex: 1, StoreTs: stale})
		}},
	}
	for i, c := range cases {
		if err := c.apply(uint64(2 + i)); !errors.Is(err, ErrStaleTimestamp) {
			t.Errorf("%s at store ts %d over L=100 = %v, want ErrStaleTimestamp", c.name, stale, err)
		}
	}

	if keyPresent(t, n, kv.LockKey(1, key)) {
		t.Error("the stale prewrite left a lock")
	}
	if _, sealed, err := n.sealIndex(1); err != nil || sealed {
		t.Errorf("the stale seal sealed the partition (sealed=%v, err=%v)", sealed, err)
	}
	if sp, err := n.GCSafePoint(1); err != nil || sp != 0 {
		t.Errorf("the stale gc moved the safe point to %d (err %v)", sp, err)
	}
	if has, err := n.hasRangeRecord(2); err != nil || has {
		t.Errorf("the stale split claimed partition 2 (has=%v, err=%v)", has, err)
	}
	if got := newestTS(t, n, 1); got != 100 {
		t.Errorf("NewestAppliedTS = %d, want 100", got)
	}
	if got, err := n.readAppliedIndex(1); err != nil || got != 1 {
		t.Errorf("applied index = %d, %v; want 1", got, err)
	}
}

func TestASplitChildStartsAtTheSplitTimestamp(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 10); err != nil {
		t.Fatal(err)
	}
	if err := writeAt(n, 2, 150, 60); err != nil {
		t.Fatal(err)
	}
	if err := n.applySplit(1, 3, &rpc.SplitCommand{NewPid: 2, SplitAt: 40, StoreTs: 300}); err != nil {
		t.Fatalf("split at store ts 300: %v", err)
	}
	if got := newestTS(t, n, 2); got != 300 {
		t.Errorf("the split child's NewestAppliedTS = %d, want the split's 300", got)
	}
	if got := newestTS(t, n, 1); got != 300 {
		t.Errorf("the parent's NewestAppliedTS = %d, want 300", got)
	}
}

// A corrupt applied-state value is an error on both sides of a snapshot,
// never a default: a copy of it would stop the follower it is sent to, and
// installing would land L=0 on a replica whose peers hold a real L.
func TestACorruptAppliedStateFailsACopyAndItsInstall(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	corrupt := []byte{1, 2, 3, 4, 5}

	payload, err := encodeSnapshotBatch(1, []kv.Op{
		{Key: kv.VertexStubKey(1, 9), Val: []byte("v"), Version: 150},
		{Key: kv.AppliedIndexKey(1), Val: corrupt, Version: 150},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.InstallSnapshot(1, 7, payload); err == nil {
		t.Error("a snapshot carrying a corrupt applied state was installed")
	}
	if !keyPresent(t, n, kv.VertexStubKey(1, 1)) {
		t.Error("the refused install dropped the replica's existing rows")
	}

	// A managed snapshot with no versions is refused too, and also before
	// anything is dropped.
	unversioned, err := encodeSnapshotBatch(1, []kv.Op{
		{Key: kv.VertexStubKey(1, 9), Val: []byte("v")},
		{Key: kv.AppliedIndexKey(1), Val: appliedOp(1, 7, 150).Val},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.InstallSnapshot(1, 7, unversioned); err == nil {
		t.Error("a managed snapshot carrying no versions was installed")
	}
	if !keyPresent(t, n, kv.VertexStubKey(1, 1)) {
		t.Error("the refused unversioned install dropped the replica's existing rows")
	}

	if err := n.data.ApplyOpsAt(200, []kv.Op{{Key: kv.AppliedIndexKey(1), Val: corrupt}}); err != nil {
		t.Fatal(err)
	}
	b, err := n.OpenSnapshot(1, 7, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(context.Background()); err == nil {
		t.Error("a copy of a corrupt applied state was written")
	}
}

// A read at ts on a replica is final only once nothing stamped at or below
// ts can still land there: a write stamped below ts by another proposer may
// be in flight, and §5.0's rule admits it as long as it is above L. Settle
// closes that window. Before it, a late write at 120 lands under a read at
// 150; after it, the same write is refused, and Settle proposed nothing
// when L was already past.
func TestSettleClosesTimeThroughTheReadTimestamp(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	n.localTS.Store(200) // the timestamp source has moved on, as PD would
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Settle(ctx, 1, 150); err != nil {
		t.Fatalf("Settle(150) over L=100: %v", err)
	}
	if got := newestTS(t, n, 1); got < 150 {
		t.Fatalf("after Settle(150) L = %d, want >= 150", got)
	}
	if err := writeAt(n, 1000, 120, 2); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("a write stamped 120 after Settle(150) = %v, want ErrStaleTimestamp", err)
	}
	idx, err := n.AppliedIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Settle(ctx, 1, 150); err != nil {
		t.Fatal(err)
	}
	if again, _ := n.AppliedIndex(1); again != idx {
		t.Errorf("Settle with L already past proposed something: applied index %d -> %d", idx, again)
	}
}

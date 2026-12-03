package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// Direct-mode transaction steps, applied through the state machine: a held
// lock holds back the partition's published closed timestamp, a commit lands
// its rows at commit_ts underneath newer writes, and Node.Write waits out a
// lock rather than writing under it.

func directCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// mint takes a fresh timestamp from the node's source, as a coordinator
// takes one from the TSO.
func mint(t *testing.T, n *Node, pid uint32) uint64 {
	t.Helper()
	ts, err := n.CommitTSForTest(context.Background(), pid)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func closedTS(t *testing.T, n *Node, pid uint32) uint64 {
	t.Helper()
	l, err := n.ClosedTS(pid)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func rawNewestTS(t *testing.T, n *Node, pid uint32) uint64 {
	t.Helper()
	l, err := n.newestTS(pid)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func putMut(key []byte, val string) []txn.Mutation {
	return []txn.Mutation{{Key: key, Value: []byte(val), Kind: txn.KindPut}}
}

// presentAt reports whether key has a live version visible at ts.
func presentAt(t *testing.T, n *Node, pid uint32, ts uint64, key []byte) bool {
	t.Helper()
	var found bool
	if err := n.ReadAt(ts, pid, func(x *kv.Txn) error {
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

func TestAHeldLockHoldsBackClosedTS(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 10)

	s := mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(k, "v"), nil, nil, k, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	for range 3 {
		if err := n.proposeClose(ctx, 1, 0); err != nil {
			t.Fatal(err)
		}
	}
	if raw := rawNewestTS(t, n, 1); raw <= s {
		t.Fatalf("raw L = %d after closes, want past the start %d", raw, s)
	}
	if got := closedTS(t, n, 1); got >= s {
		t.Errorf("ClosedTS = %d while a lock at %d is held, want below it", got, s)
	}
	if got := newestTS(t, n, 1); got >= s {
		t.Errorf("NewestAppliedTS = %d while a lock at %d is held, want below it", got, s)
	}
	held := n.HeldLocks(1)
	if len(held) != 1 || string(held[0].Key) != string(k) || held[0].Lock.StartTS != s {
		t.Fatalf("HeldLocks = %+v, want the one lock on %x at %d", held, k, s)
	}

	c := mint(t, n, 1)
	if err := r.DirectCommit(ctx, 1, [][]byte{k}, true, s, c); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := closedTS(t, n, 1); got < c {
		t.Errorf("ClosedTS = %d after the commit, want at or above commit_ts %d", got, c)
	}
	if held := n.HeldLocks(1); len(held) != 0 {
		t.Errorf("HeldLocks after the commit = %+v, want none", held)
	}
}

func readCounter(t *testing.T, n *Node, key []byte) uint64 {
	t.Helper()
	v := readKey(t, n, key)
	if len(v) != 8 {
		t.Fatalf("counter %x is %d bytes", key, len(v))
	}
	return binary.BigEndian.Uint64(v)
}

func TestACommitLandsRowsAtCommitTSUnderNewerWrites(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k1 := kv.VertexStubKey(1, 100)
	card := kv.LabelCardinalityKey(1, 7)

	s := mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(k1, "v1"), nil,
		[]txn.CounterDelta{{Key: card, Delta: 1}}, k1, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	c := mint(t, n, 1)
	// A direct write after commit_ts was minted: raw L passes commit_ts, so
	// the commit's own store_ts must be fresh while its rows go below it.
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, 200, []uint16{7})
	}); err != nil {
		t.Fatal(err)
	}
	if raw := rawNewestTS(t, n, 1); raw <= c {
		t.Fatalf("raw L = %d, want past commit_ts %d", raw, c)
	}
	if err := r.DirectCommit(ctx, 1, [][]byte{k1}, true, s, c); err != nil {
		t.Fatalf("commit under a newer write: %v", err)
	}
	if !presentAt(t, n, 1, c, k1) {
		t.Errorf("a read at commit_ts %d does not see the committed row", c)
	}
	if presentAt(t, n, 1, c-1, k1) {
		t.Errorf("a read at %d, below commit_ts, sees the committed row", c-1)
	}
	if got := readCounter(t, n, card); got != 2 {
		t.Errorf("label cardinality = %d, want 2: the write's increment and the commit's delta", got)
	}
}

func TestNodeWriteToALockedKeyRetriesUntilTheLockGoes(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 10)

	s := mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(k, "txn"), nil, nil, k, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- n.Write(ctx, 1, func(x *kv.Txn) error { return x.Set(k, []byte("direct")) })
	}()
	select {
	case err := <-done:
		t.Fatalf("Node.Write to a locked key returned (%v) while the lock was held", err)
	case <-time.After(200 * time.Millisecond):
	}
	if keyPresent(t, n, k) {
		t.Fatalf("the locked key holds %q, want nothing while the lock is held", readKey(t, n, k))
	}
	if err := r.DirectRollback(ctx, 1, [][]byte{k}, true, s); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Node.Write after the rollback: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Node.Write did not complete after the lock went")
	}
	if got := string(readKey(t, n, k)); got != "direct" {
		t.Errorf("key = %q after the write, want %q", got, "direct")
	}
}

func TestApplyEventCarriesClosedTS(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 10)
	rec := recordEvents(n)

	s := mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(k, "v"), nil, nil, k, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	before := len(rec.all())
	if err := n.proposeClose(ctx, 1, 0); err != nil {
		t.Fatal(err)
	}
	evs := rec.all()[before:]
	if len(evs) == 0 {
		t.Fatal("the close reported no event")
	}
	for _, e := range evs {
		if e.TS <= s {
			t.Errorf("close event TS = %d, want past the start %d", e.TS, s)
		}
		if e.NewestTS >= s {
			t.Errorf("event NewestTS = %d while a lock at %d is held, want below it", e.NewestTS, s)
		}
	}

	c := mint(t, n, 1)
	before = len(rec.all())
	if err := r.DirectCommit(ctx, 1, [][]byte{k}, true, s, c); err != nil {
		t.Fatalf("commit: %v", err)
	}
	evs = rec.all()[before:]
	if len(evs) != 1 {
		t.Fatalf("the commit reported %d events, want 1", len(evs))
	}
	e := evs[0]
	// The commit's rows are reported at commit_ts, where a reader finds them.
	if e.TS != c {
		t.Errorf("commit event TS = %d, want commit_ts %d", e.TS, c)
	}
	if e.NewestTS < c {
		t.Errorf("commit event NewestTS = %d, want at or above commit_ts %d", e.NewestTS, c)
	}
	var sawRow bool
	for _, op := range e.Ops {
		if string(op.Key) == string(k) && string(op.Val) == "v" {
			sawRow = true
		}
	}
	if !sawRow {
		t.Errorf("commit event ops %+v do not carry the committed row", e.Ops)
	}
}

func TestLocksSurviveARestartAndAMerge(t *testing.T) {
	t.Run("restart", func(t *testing.T) {
		raftDir, dataDir := t.TempDir(), t.TempDir()
		n := openManagedNodeAt(t, raftDir, dataDir)
		ctx := directCtx(t)
		k := kv.VertexStubKey(1, 10)
		s := mint(t, n, 1)
		if err := (&TxnRouter{Node: n}).DirectPrewrite(ctx, 1, putMut(k, "v"), nil, nil, k, s, 60_000); err != nil {
			t.Fatalf("prewrite: %v", err)
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		n = openManagedNodeAt(t, raftDir, dataDir)
		held := n.HeldLocks(1)
		if len(held) != 1 || string(held[0].Key) != string(k) || held[0].Lock.StartTS != s {
			t.Fatalf("HeldLocks after a restart = %+v, want the lock on %x at %d", held, k, s)
		}
		if got := closedTS(t, n, 1); got >= s {
			t.Errorf("ClosedTS after a restart = %d, want below the held lock's start %d", got, s)
		}
	})

	t.Run("merge", func(t *testing.T) {
		n := openManagedNode(t)
		seedVertices(t, n, 1, 10, 60)
		ctx := directCtx(t)
		if err := n.Split(ctx, 1, 2, 50); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
		// Two managed partitions need a timestamp source that orders across
		// them, as PD would.
		var next atomic.Uint64
		next.Store(max(rawNewestTS(t, n, 1), rawNewestTS(t, n, 2)))
		f := func(context.Context) (uint64, error) { return next.Add(1), nil }
		n.tsFn.Store(&f)

		k := kv.VertexStubKey(2, 60)
		s := mint(t, n, 2)
		if err := (&TxnRouter{Node: n}).DirectPrewrite(ctx, 2, putMut(k, "v"), nil, nil, k, s, 60_000); err != nil {
			t.Fatalf("prewrite on the donor: %v", err)
		}
		if got := n.HeldLocks(2); len(got) != 1 {
			t.Fatalf("donor HeldLocks = %+v, want one", got)
		}
		if err := n.Merge(ctx, 1, 2); err != nil {
			t.Fatalf("merge: %v", err)
		}
		held := n.HeldLocks(1)
		if len(held) != 1 || held[0].Lock.StartTS != s {
			t.Fatalf("acceptor HeldLocks after the merge = %+v, want the donor's lock at %d", held, s)
		}
		if got := closedTS(t, n, 1); got >= s {
			t.Errorf("acceptor ClosedTS after the merge = %d, want below the moved lock's start %d", got, s)
		}
	})
}

// A split moves a locked vertex's lock with it: the child holds it and the
// parent no longer does.
func TestASplitMovesALockWithItsVertex(t *testing.T) {
	n := openManagedNode(t)
	seedVertices(t, n, 1, 10, 60)
	ctx := directCtx(t)
	k := kv.VertexStubKey(1, 60)
	s := mint(t, n, 1)
	if err := (&TxnRouter{Node: n}).DirectPrewrite(ctx, 1, putMut(k, "v"), nil, nil, k, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	if got := n.HeldLocks(1); len(got) != 0 {
		t.Errorf("parent HeldLocks after the split = %+v, want none", got)
	}
	if got := n.HeldLocks(2); len(got) != 1 || got[0].Lock.StartTS != s {
		t.Errorf("child HeldLocks after the split = %+v, want the moved lock at %d", got, s)
	}
	if got := closedTS(t, n, 2); got >= s {
		t.Errorf("child ClosedTS = %d, want below the moved lock's start %d", got, s)
	}
}

// Two deltas on one counter key make the commit's batch write that key
// twice at one version; the last write is the one that counts. (Badger's
// memtable keeps the last of two such writes anyway; stampVersions does not
// rely on it, see TestStampVersionsKeepsTheLastWritePerVersion.)
func TestACommitAppliesEveryDeltaOnOneCounter(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	r := &TxnRouter{Node: n}
	k := kv.VertexStubKey(1, 10)
	card := kv.LabelCardinalityKey(1, 9)
	s := mint(t, n, 1)
	if err := r.DirectPrewrite(ctx, 1, putMut(k, "v"), nil,
		[]txn.CounterDelta{{Key: card, Delta: 1}, {Key: card, Delta: 2}}, k, s, 60_000); err != nil {
		t.Fatalf("prewrite: %v", err)
	}
	if err := r.DirectCommit(ctx, 1, [][]byte{k}, true, s, mint(t, n, 1)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := readCounter(t, n, card); got != 3 {
		t.Errorf("counter = %d, want 3", got)
	}
}

// An unmanaged store has no versions to check: a direct step is refused as
// a verdict, and the partition keeps applying.
func TestAnUnmanagedStoreRefusesDirectSteps(t *testing.T) {
	n := openUnmanagedNode(t)
	ctx := directCtx(t)
	k := kv.VertexStubKey(1, 10)
	err := (&TxnRouter{Node: n}).DirectPrewrite(ctx, 1, putMut(k, "v"), nil, nil, k, 5, 60_000)
	if !errors.Is(err, ErrDirectNeedsManagedStore) {
		t.Fatalf("direct prewrite on an unmanaged store = %v, want ErrDirectNeedsManagedStore", err)
	}
	if err := n.Write(ctx, 1, func(x *kv.Txn) error { return x.Set(k, []byte("w")) }); err != nil {
		t.Fatalf("a write after the refusal: %v", err)
	}
	if got := string(readKey(t, n, k)); got != "w" {
		t.Errorf("key = %q, want %q", got, "w")
	}
}

func TestStampVersionsKeepsTheLastWritePerVersion(t *testing.T) {
	ops := []kv.Op{
		{Key: []byte("c"), Val: []byte("1")},
		{Key: []byte("row"), Val: []byte("r"), Version: 7},
		{Key: []byte("c"), Val: []byte("3")},
		{Key: []byte("d"), Delete: true},
	}
	got := stampVersions(ops, 20)
	want := []kv.Op{
		{Key: []byte("row"), Val: []byte("r"), Version: 7},
		{Key: []byte("c"), Val: []byte("3"), Version: 20},
		{Key: []byte("d"), Delete: true, Version: 20},
	}
	if len(got) != len(want) {
		t.Fatalf("stampVersions = %+v, want %+v", got, want)
	}
	for i := range want {
		g, w := got[i], want[i]
		if string(g.Key) != string(w.Key) || string(g.Val) != string(w.Val) ||
			g.Delete != w.Delete || g.Version != w.Version {
			t.Errorf("op %d = %+v, want %+v", i, g, w)
		}
	}
	if ops[0].Version != 0 {
		t.Error("stampVersions modified its input")
	}
}

// A forwarded direct commit's ErrNoLock keeps its class across the wire:
// the coordinator reads it on a secondary as "already committed there".
func TestErrNoLockSurvivesTheWire(t *testing.T) {
	err := fmt.Errorf("apply: %w", txn.ErrNoLock)
	if got := stepError(stepResponse(err)); !errors.Is(got, txn.ErrNoLock) {
		t.Errorf("ErrNoLock over the wire = %v, want ErrNoLock", got)
	}
}

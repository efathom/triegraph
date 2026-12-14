package cluster

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// A split's entry can replay after a crash at any point in applySplit, and
// must leave the same bytes as one uninterrupted application.
//
// The crash the nemesis actually found: killed after the applied index was
// recorded but before the moved rows were deleted from the old partition,
// the replica kept them for good and disagreed with its peers at the same
// index. Here every prefix of the step sequence is left as a crash would
// leave it, and the replay must finish the job.
func TestSplitReplaysToTheSameBytesFromAnyCrashPoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := &rpc.SplitCommand{NewPid: 2, SplitAt: 40, StoreTs: 0}

	// The reference: an uninterrupted split.
	ref := singleNode(t)
	seedVertices(t, ref, 1, 10, 20, 30, 40, 50, 60)
	if err := ref.Split(ctx, 1, 2, 40); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the reference's new partition", func() bool { return ref.LeaderID(2) != 0 })
	wantOld, wantNew := countVertices(t, ref, 1), countVertices(t, ref, 2)
	if wantOld != 3 || wantNew != 3 {
		t.Fatalf("reference split holds %d/%d vertices, want 3/3", wantOld, wantNew)
	}

	// Crash point A: rows copied and new range claimed, nothing else --
	// the state after step 1. Replaying must not re-copy (it would clobber
	// the new partition's later writes) and must narrow and delete.
	n := singleNode(t)
	seedVertices(t, n, 1, 10, 20, 30, 40, 50, 60)
	r, _ := n.Range(1)
	moved, err := n.data.ExtractRange(1, 40, r.Hi, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.data.ApplyVersionedOps(moved); err != nil {
		t.Fatal(err)
	}
	if err := n.data.ApplyOps([]kv.Op{rangeOp(2, kv.VIDRange{Lo: 40, Hi: r.Hi}, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := n.applySplit(1, 99, cmd); err != nil {
		t.Fatalf("replay from crash point A: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("after replay from A the old partition holds %d vertices, want %d", got, wantOld)
	}
	if got := countVertices(t, n, 2); got != wantNew {
		t.Errorf("after replay from A the new partition holds %d vertices, want %d", got, wantNew)
	}
	if got, _ := n.Range(1); got != (kv.VIDRange{Lo: r.Lo, Hi: 40}) {
		t.Errorf("after replay from A the old range is %+v", got)
	}

	// Crash point B: everything but the deletion -- the old code's
	// applied-index write was here, and the rows below stayed forever.
	n = singleNode(t)
	seedVertices(t, n, 1, 10, 20, 30, 40, 50, 60)
	r, _ = n.Range(1)
	moved, _ = n.data.ExtractRange(1, 40, r.Hi, 2)
	_ = n.data.ApplyVersionedOps(moved)
	_ = n.data.ApplyOps([]kv.Op{
		rangeOp(2, kv.VIDRange{Lo: 40, Hi: r.Hi}, 0),
		rangeOp(1, kv.VIDRange{Lo: r.Lo, Hi: 40}, 0),
	})
	if got := countVertices(t, n, 1); got != 6 {
		t.Fatalf("crash point B should leave all 6 vertices in the old partition, has %d", got)
	}
	if err := n.applySplit(1, 99, cmd); err != nil {
		t.Fatalf("replay from crash point B: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("after replay from B the old partition holds %d vertices, want %d -- "+
			"the moved rows were never deleted", got, wantOld)
	}

	// And a replay of a finished split changes nothing.
	if err := n.applySplit(1, 100, cmd); err != nil {
		t.Fatalf("replay of a finished split: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("a second replay changed the old partition to %d vertices", got)
	}
	if got := countVertices(t, n, 2); got != wantNew {
		t.Errorf("a second replay changed the new partition to %d vertices", got)
	}
}

// A sealed partition is being copied by a merge; nothing may change it.
// Split of a sealed partition and merge INTO a sealed partition are both
// refused at proposal, and rejected at apply on every replica.
func TestASealedPartitionRefusesSplitAndMerge(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70) // 1 = [0,50), 2 = [50,inf)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := n.seal(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}
	if err := n.Split(ctx, 2, 3, 100); !errors.Is(err, ErrSealed) {
		t.Fatalf("Split of a sealed partition = %v, want ErrSealed", err)
	}
	if err := n.Merge(ctx, 2, 1); !errors.Is(err, ErrSealed) {
		t.Fatalf("Merge into a sealed partition = %v, want ErrSealed", err)
	}
	// And at apply, for an entry that got in anyway: the verdict is a
	// rejection, the index advances, nothing moves.
	before := countVertices(t, n, 2)
	err := n.applySplit(2, 999, &rpc.SplitCommand{NewPid: 3, SplitAt: 100})
	if err == nil || !raftx.IsRejection(err) {
		t.Fatalf("applySplit on a sealed partition = %v, want a rejection", err)
	}
	if got := countVertices(t, n, 2); got != before {
		t.Errorf("the sealed partition changed: %d -> %d vertices", before, got)
	}
	if has, _ := n.hasRangeRecord(3); has {
		t.Error("the split claimed a new partition despite the seal")
	}
}

// A partition merged away and retired must NOT be resurrected from the
// static config at the next Open. It was: a base config partition the
// nemesis merged left surviving replicas leading its group id at a high
// index, while a restarted node re-bootstrapped it fresh (empty raftdb,
// 6-voter bootstrap, lastIndex ~6) -- and the live leader's heartbeat,
// carrying a commit that fresh log did not have, panicked etcd/raft with
// "tocommit out of range". A durable tombstone makes the retirement
// survive the restart.
func TestARetiredConfigPartitionIsNotResurrected(t *testing.T) {
	raftDir, dataDir := t.TempDir(), t.TempDir()
	cfg := Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		RaftDir: raftDir, DataDir: dataDir, TickMS: 5,
		// Partition 2 is a base config partition, as the chaos gate has.
		Partitions: map[uint32]Partition{
			1: {Voters: []uint64{1}},
			2: {Voters: []uint64{1}},
		},
	}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, pid := range []uint32{1, 2} {
		if err := n.Campaign(pid); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "both partitions to lead", func() bool { return n.LeaderID(1) == 1 && n.LeaderID(2) == 1 })
	// Give partition 2 a range record and a row, then simulate the merge
	// having deleted its range record (what applyMerge does on the
	// acceptor) so retireDonor will act.
	if err := n.SetRange(ctx, 2, kv.VIDRange{Lo: 100, Hi: 200}); err != nil {
		t.Fatal(err)
	}
	if err := n.Write(ctx, 2, func(x *kv.Txn) error { return x.CreateVertex(2, 150, []uint16{7}) }); err != nil {
		t.Fatal(err)
	}
	if err := n.Write(ctx, 2, func(x *kv.Txn) error {
		return x.Delete(kv.PartitionRangeKey(2))
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.retireDonor(2); err != nil {
		t.Fatal(err)
	}
	if retired, _ := n.isRetired(2); !retired {
		t.Fatal("retireDonor left no tombstone")
	}
	_ = n.Close()

	// Reopen against the same dirs and config. Partition 2 is still in the
	// config, but the tombstone must keep it from starting.
	cfg.Listener = nil
	n2, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = n2.Close() }()
	for _, pid := range n2.Partitions() {
		if pid == 2 {
			t.Fatal("partition 2 was resurrected from the config after retirement")
		}
	}
	if retired, _ := n2.isRetired(2); !retired {
		t.Error("the tombstone did not survive the restart")
	}
}

// A seal fences EVERY mutating transactional step.
//
// #52 let COMMIT/RESOLVE/CHECK_PRIMARY through the seal because rejecting
// the commit of an in-flight 2PC lost half a transfer. That loss was real,
// but its cause was the DROP, not the refusal: the refusal went to a
// coordinator that did not retry. Now the refusal travels to the client as
// txn.ErrMoved (TxnRouter.writeTxn) and the coordinator re-routes it to the
// key's new owner, so the donor can be frozen at its seal entry — which is
// what makes every acceptor replica copy the same bytes. See
// internal_docs/adr/0002-topology-fence-and-reroute.md.
func TestASealFencesEveryMutatingStep(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70) // 1 = [0,50), 2 = [50,inf)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Prewrite a key on partition 2 BEFORE the seal, so a lock exists.
	key := kv.VertexStubKey(2, 60)
	const startTS = 100
	pw := txn.PrewriteCommand(2, []txn.Mutation{{Key: key, Value: []byte("v"), Kind: txn.KindPut}}, key, startTS, 60_000)
	if err := n.WriteTxn(ctx, 2, pw); err != nil {
		t.Fatalf("prewrite before seal: %v", err)
	}

	if _, err := n.seal(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}

	// A NEW prewrite is refused.
	pw2 := txn.PrewriteCommand(2, []txn.Mutation{{Key: kv.VertexStubKey(2, 61), Value: []byte("w"), Kind: txn.KindPut}},
		kv.VertexStubKey(2, 61), 200, 60_000)
	if err := n.WriteTxn(ctx, 2, pw2); !errors.Is(err, ErrSealed) {
		t.Fatalf("prewrite after seal = %v, want ErrSealed", err)
	}
	// And so is every other mutating step: the fence covers what the
	// router will re-route, not only what it can abandon.
	if err := n.WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{key}, startTS, 150)); !errors.Is(err, ErrSealed) {
		t.Fatalf("commit after seal = %v, want ErrSealed", err)
	}
	if err := n.WriteTxn(ctx, 2, txn.RollbackCommand(2, [][]byte{key}, startTS)); !errors.Is(err, ErrSealed) {
		t.Fatalf("rollback after seal = %v, want ErrSealed", err)
	}
	if err := n.WriteTxn(ctx, 2, txn.CheckPrimaryCommand(2, key, startTS, 60_000)); !errors.Is(err, ErrSealed) {
		t.Fatalf("check primary after seal = %v, want ErrSealed", err)
	}
	if err := n.WriteTxn(ctx, 2, txn.ResolveCommand(2, key, startTS, txn.StatusRolledBack, 0)); !errors.Is(err, ErrSealed) {
		t.Fatalf("resolve after seal = %v, want ErrSealed", err)
	}
}

// replayNode is a managed one-partition node with nothing proposing on its
// own: the closer would add entries while a test compares two states.
func replayNode(t *testing.T) *Node {
	t.Helper()
	return newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = -1
	})
}

// logEntries returns pid's committed entries in (from, to] that carry a
// command, holding the command as the apply loop is handed it: without
// raftx's proposal header.
func logEntries(t *testing.T, n *Node, pid uint32, from, to uint64) []*raftpb.Entry {
	t.Helper()
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		t.Fatal(err)
	}
	es, err := st.Entries(from+1, to+1, ^uint64(0))
	if err != nil {
		t.Fatal(err)
	}
	var out []*raftpb.Entry
	for _, e := range es {
		if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		cmd, err := raftx.EntryPayload(e.GetData())
		if err != nil {
			t.Fatalf("entry %d: %v", e.GetIndex(), err)
		}
		out = append(out, &raftpb.Entry{Index: e.Index, Term: e.Term, Data: cmd})
	}
	return out
}

// checkReplay takes a copy of src's partition 1 now, at M, labels it as of
// from, installs it on a fresh node and applies the entries (from, M] over
// it through the real apply: the result must be src's state at M. That is
// what a copy whose read caught rows from after its label must survive,
// since raft applies those entries again after installing it.
func checkReplay(t *testing.T, src *Node, from uint64) {
	t.Helper()
	// The state machine's own index: the group's may not have caught up
	// with the last entry the state machine landed.
	m := src.appliedIndex(1)
	entries := logEntries(t, src, 1, from, m)
	if len(entries) == 0 {
		t.Fatalf("no commands in (%d, %d] to replay", from, m)
	}
	_, desc := buildCopy(t, src, 1, from)
	dst := replayNode(t)
	stageCopy(t, src.snaps, dst.snaps, desc)
	if err := dst.InstallSnapshot(1, from, desc); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := dst.apply(1, e.GetIndex(), e.GetData()); err != nil && !raftx.IsRejection(err) {
			t.Fatalf("replaying entry %d: %v", e.GetIndex(), err)
		}
	}
	// A replayed entry is stale over the copy (its timestamp is at or below
	// the copy's L), and a stale entry records nothing, not even its index
	// (requireFresh): the applied index may stay at the label. Everything
	// else is the source's.
	sameStateButAppliedIndex(t, dst, src, 1)
	if got := dst.appliedIndex(1); got < from {
		t.Errorf("applied index after the replay = %d, below the copy's label %d", got, from)
	}

	// The next fresh command records its index as on the source, and then
	// the two are alike in full.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := src.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(kv.DataKey(1, []byte("after the replay"), 1), []byte("fresh"))
	}); err != nil {
		t.Fatal(err)
	}
	next := logEntries(t, src, 1, m, src.appliedIndex(1))
	if len(next) == 0 {
		t.Fatal("the fresh write is not in the log")
	}
	for _, e := range next {
		if err := dst.apply(1, e.GetIndex(), e.GetData()); err != nil && !raftx.IsRejection(err) {
			t.Fatalf("applying entry %d: %v", e.GetIndex(), err)
		}
	}
	if got, want := dst.appliedIndex(1), next[len(next)-1].GetIndex(); got != want {
		t.Errorf("applied index after the fresh write = %d, want %d", got, want)
	}
	sameState(t, dst, src, 1)
}

// sameStateButAppliedIndex is sameState with the applied state's index
// left out: its L, and every other row and version, must match.
func sameStateButAppliedIndex(t *testing.T, got, want *Node, pid uint32) {
	t.Helper()
	applied := string(kv.AppliedIndexKey(pid))
	g, w := dumpPartition(t, got, pid), dumpPartition(t, want, pid)
	_, gl, gerr := decodeAppliedState(pid, g[applied])
	_, wl, werr := decodeAppliedState(pid, w[applied])
	if gerr != nil || werr != nil || gl != wl {
		t.Errorf("L = %d (%v), want %d (%v)", gl, gerr, wl, werr)
	}
	delete(g, applied)
	delete(w, applied)
	if !maps.EqualFunc(g, w, bytes.Equal) {
		t.Errorf("partition %d rows differ: %d keys, want %d", pid, len(g), len(w))
	}
	if gv, wv := dumpVersions(t, got, pid), dumpVersions(t, want, pid); !slices.Equal(gv, wv) {
		t.Errorf("partition %d versions differ:\n got %d: %v\nwant %d: %v", pid, len(gv), gv, len(wv), wv)
	}
}

// Every command kind, replayed over a copy newer than its label, leaves
// the state the copy's source has.
func TestReplayingEntriesOverANewerCopyGivesTheSameState(t *testing.T) {
	cases := map[string]func(t *testing.T, n *Node){
		"plain write": func(t *testing.T, n *Node) {
			writeHistory(t, n)
		},
		"prewrite, commit, rollback": func(t *testing.T, n *Node) {
			ctx, r := directCtx(t), &TxnRouter{Node: n}
			k1, k2 := kv.VertexStubKey(1, 10), kv.VertexStubKey(1, 11)
			start := mint(t, n, 1)
			if err := r.Prewrite(ctx, 1, putMut(k1, "committed"), k1, start, 60_000); err != nil {
				t.Fatal(err)
			}
			if err := r.Commit(ctx, 1, [][]byte{k1}, start, mint(t, n, 1)); err != nil {
				t.Fatal(err)
			}
			start = mint(t, n, 1)
			if err := r.Prewrite(ctx, 1, putMut(k2, "rolled back"), k2, start, 60_000); err != nil {
				t.Fatal(err)
			}
			if err := r.Rollback(ctx, 1, [][]byte{k2}, start); err != nil {
				t.Fatal(err)
			}
			k3 := kv.VertexStubKey(1, 12)
			start = mint(t, n, 1)
			if err := r.DirectPrewrite(ctx, 1, putMut(k3, "direct"), nil, nil, nil, nil, k3, start, 60_000); err != nil {
				t.Fatal(err)
			}
			if err := r.DirectCommit(ctx, 1, [][]byte{k3}, true, start, mint(t, n, 1)); err != nil {
				t.Fatal(err)
			}
			start = mint(t, n, 1)
			if err := r.DirectPrewrite(ctx, 1, putMut(k1, "direct rolled back"), nil, nil, nil, nil, k1, start, 60_000); err != nil {
				t.Fatal(err)
			}
			if err := r.DirectRollback(ctx, 1, [][]byte{k1}, true, start); err != nil {
				t.Fatal(err)
			}
		},
		"lock resolution": func(t *testing.T, n *Node) {
			ctx, r := directCtx(t), &TxnRouter{Node: n}
			primary, secondary := kv.VertexStubKey(1, 10), kv.VertexStubKey(1, 11)
			start := mint(t, n, 1)
			muts := append(putMut(primary, "p"), putMut(secondary, "s")...)
			if err := r.Prewrite(ctx, 1, muts, primary, start, 1); err != nil {
				t.Fatal(err)
			}
			l := txn.Lock{Primary: primary, StartTS: start, TTLMillis: 1}
			later := uint64(time.Now().Add(time.Hour).UnixMilli())
			if st, err := r.Resolve(ctx, secondary, l, later); err != nil || st != txn.StatusRolledBack {
				t.Fatalf("Resolve = %v, %v; want rolled back", st, err)
			}
		},
		"close": func(t *testing.T, n *Node) {
			for i := 0; i < 3; i++ {
				if err := n.proposeClose(directCtx(t), 1, 0); err != nil {
					t.Fatal(err)
				}
			}
		},
		"gc": func(t *testing.T, n *Node) {
			writeHistory(t, n)
			if err := n.ProposeGC(directCtx(t), 1, mint(t, n, 1)); err != nil {
				t.Fatal(err)
			}
		},
		"split and merge": func(t *testing.T, n *Node) {
			ctx := directCtx(t)
			// Two partitions need a timestamp source that orders across
			// them, and there is no PD here.
			f := counterFrom(rawNewestTS(t, n, 1))
			n.tsFn.Store(&f)
			if err := n.Split(ctx, 1, 2, 50); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
			if err := n.Merge(ctx, 1, 2); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, drive := range cases {
		t.Run(name, func(t *testing.T) {
			src := replayNode(t)
			seedVertices(t, src, 1, 10, 20, 60, 70)
			g, err := src.group(1)
			if err != nil {
				t.Fatal(err)
			}
			from := g.AppliedIndex()
			drive(t, src)
			checkReplay(t, src, from)
		})
	}
}

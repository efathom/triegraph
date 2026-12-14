package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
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
	return replayNodeIn(t, true)
}

func replayNodeIn(t *testing.T, managed bool) *Node {
	t.Helper()
	return newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(managed)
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

// writeBuild writes an opened copy and returns its descriptor.
func writeBuild(t *testing.T, b raftx.SnapshotBuild) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	desc, err := b.Write(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return desc
}

// replayOver installs the copy desc of src's partition 1, labelled from, on
// a fresh node, after setup (if any) has given that node what else the
// entries need. It then applies src's entries (from, M] over it through the
// real apply, as raft does after an install, and requires src's state at M,
// applied state included. It returns how many entries applied and how many
// were rejected.
func replayOver(t *testing.T, src *Node, from uint64, desc []byte, setup func(t *testing.T, dst *Node)) (applied, rejected int) {
	t.Helper()
	// The state machine's own index: the group's may not have caught up
	// with the last entry the state machine landed.
	m := src.appliedIndex(1)
	entries := logEntries(t, src, 1, from, m)
	if len(entries) == 0 {
		t.Fatalf("no commands in (%d, %d] to replay", from, m)
	}
	dst := replayNodeIn(t, src.data.Managed())
	if setup != nil {
		setup(t, dst)
	}
	stageCopy(t, src.snaps, dst.snaps, desc)
	if err := dst.InstallSnapshot(1, from, desc); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		switch err := dst.apply(1, e.GetIndex(), e.GetData()); {
		case err == nil:
			applied++
		case raftx.IsRejection(err):
			rejected++
		default:
			t.Fatalf("replaying entry %d: %v", e.GetIndex(), err)
		}
	}
	sameState(t, dst, src, 1)
	return applied, rejected
}

// replayCase is one command kind for the replay tests: prep runs before the
// copy's label, drive after it, and drive returns what a node replaying
// its entries needs beforehand (nil: nothing).
type replayCase struct {
	prep  func(t *testing.T, n *Node)
	drive func(t *testing.T, n *Node) (setup func(t *testing.T, dst *Node))
}

// withCounter gives n a timestamp source that orders across partitions,
// which a split or merge needs and which there is no PD here to give.
func withCounter(t *testing.T, n *Node) {
	t.Helper()
	f := counterFrom(rawNewestTS(t, n, 1))
	n.tsFn.Store(&f)
}

func replayCases() map[string]replayCase {
	return map[string]replayCase{
		"plain write": {drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
			writeHistory(t, n)
			return nil
		}},
		"prewrite, commit, rollback": {drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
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
			// A direct commit lands its rows at its commit_ts, below the
			// entry's own timestamp: one of the writers a copy read at L
			// can see rows of from after its label.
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
			return nil
		}},
		"lock resolution": {drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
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
			return nil
		}},
		"close": {drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
			for i := 0; i < 3; i++ {
				if err := n.proposeClose(directCtx(t), 1, 0); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		}},
		"gc": {drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
			writeHistory(t, n)
			if err := n.ProposeGC(directCtx(t), 1, mint(t, n, 1)); err != nil {
				t.Fatal(err)
			}
			return nil
		}},
		"split": {
			prep: withCounter,
			drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
				if err := n.Split(directCtx(t), 1, 2, 50); err != nil {
					t.Fatal(err)
				}
				waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
				return nil
			},
		},
		// A merge lands the donor's rows at their own versions, below the
		// merge's timestamp: the other writer a copy read at L can see rows
		// of from after its label. The node replaying the merge needs the
		// donor as it was sealed, as every acceptor replica has it.
		"merge": {
			prep: func(t *testing.T, n *Node) {
				withCounter(t, n)
				if err := n.Split(directCtx(t), 1, 2, 50); err != nil {
					t.Fatal(err)
				}
				waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
				seedVertices(t, n, 2, 80, 90)
			},
			drive: func(t *testing.T, n *Node) func(*testing.T, *Node) {
				ctx := directCtx(t)
				seal, err := n.SealForTest(ctx, 1, 2)
				if err != nil {
					t.Fatal(err)
				}
				g, err := n.group(2)
				if err != nil {
					t.Fatal(err)
				}
				if err := g.WaitApplied(ctx, seal); err != nil {
					t.Fatal(err)
				}
				at, donor := buildCopy(t, n, 2, 0)
				if err := n.ProposeMergeForTest(ctx, 1, 2, seal); err != nil {
					t.Fatal(err)
				}
				return func(t *testing.T, dst *Node) {
					stageCopy(t, n.snaps, dst.snaps, donor)
					if err := dst.InstallSnapshot(2, at, donor); err != nil {
						t.Fatal(err)
					}
				}
			},
		},
	}
}

// Every command kind, replayed over a copy labelled before it, leaves the
// state the copy's source has, and its bodies run rather than being
// refused as stale.
//
// Two copies, both labelled N and carrying N's L, are taken of each:
//
//   - the copy OpenSnapshot makes, opened at N and written after the
//     entries have landed, so it holds whatever rows of theirs a read at
//     L_N can see (a merge's, a direct commit's);
//   - the copy read at the newest timestamp, so it holds every row of the
//     entries after N: the most any read could catch, and the case each
//     command must be idempotent over.
func TestReplayingEntriesOverANewerCopyGivesTheSameState(t *testing.T) {
	for name, c := range replayCases() {
		t.Run(name, func(t *testing.T) {
			src := replayNode(t)
			seedVertices(t, src, 1, 10, 20, 60, 70)
			if c.prep != nil {
				c.prep(t, src)
			}
			from := src.appliedIndex(1)
			l := rawNewestTS(t, src, 1)
			cs := &raftpb.ConfState{Voters: []uint64{1}}
			atL, err := src.OpenSnapshot(1, from, 1, cs)
			if err != nil {
				t.Fatal(err)
			}
			newest, err := src.openCopy(1, from, 1, cs, 0, l)
			if err != nil {
				t.Fatal(err)
			}
			setup := c.drive(t, src)
			// Over the copy OpenSnapshot makes, at least one entry must
			// run its body rather than be refused, or the test shows only
			// that a stale entry is refused.
			if applied, rejected := replayOver(t, src, from, writeBuild(t, atL), setup); applied == 0 {
				t.Errorf("read at L: every one of %d replayed entries was rejected; none ran", rejected)
			}
			// Over every row, an entry may find its own effects and refuse
			// itself as a verdict -- a merge finds its widened range no
			// longer adjacent to the donor -- which records the same
			// applied state as applying it. The state must still match.
			replayOver(t, src, from, writeBuild(t, newest), setup)
		})
	}
}

// A copy built while writes land holds exactly what was applied through
// its label: replaying the entries after the label over it gives the
// source's state. The writes go to rows the copy's walk has already passed
// and to its applied state, which it has not, so a read that saw writes
// landing under it would carry their L without all of their rows, and the
// replay would refuse them as stale and lose those rows for good.
func TestACopyBuiltWhileWritesLandMatchesItsIndex(t *testing.T) {
	for _, managed := range []bool{true, false} {
		t.Run(modeName(managed), func(t *testing.T) {
			src := replayNodeIn(t, managed)
			vids := make([]uint64, 150)
			for i := range vids {
				vids[i] = 1000 + uint64(i)
			}
			seedVertices(t, src, 1, vids...)
			smallBatches(t, 1<<10)
			from := src.appliedIndex(1)
			b, err := src.OpenSnapshot(1, from, 1, &raftpb.ConfState{Voters: []uint64{1}})
			if err != nil {
				t.Fatal(err)
			}

			// Writes run from the open until the copy is written, each a
			// vertex below every seeded one, so its rows sort before
			// whatever the walk has reached.
			var landed atomic.Int64
			stop, done := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(done)
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				for vid := uint64(999); ; vid-- {
					select {
					case <-stop:
						return
					default:
					}
					if err := src.Write(ctx, 1, func(x *kv.Txn) error {
						if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
							return err
						}
						return x.SetEdgeLocal(1, vid, 3, vid+1, 0, nil)
					}); err != nil {
						t.Errorf("write %d: %v", vid, err)
						return
					}
					landed.Add(1)
				}
			}()
			// The walk waits, after its first batch, for writes to land
			// under it.
			old := copyFlushed
			var once sync.Once
			copyFlushed = func() {
				once.Do(func() {
					deadline := time.Now().Add(10 * time.Second)
					for landed.Load() < 10 && time.Now().Before(deadline) {
						time.Sleep(time.Millisecond)
					}
				})
			}
			desc := writeBuild(t, b)
			copyFlushed = old
			close(stop)
			<-done
			if landed.Load() < 10 {
				t.Fatalf("only %d writes landed while the copy was written", landed.Load())
			}

			applied, rejected := replayOver(t, src, from, desc, nil)
			if rejected != 0 || applied == 0 {
				t.Errorf("replay applied %d entries and rejected %d; want every one applied", applied, rejected)
			}
		})
	}
}

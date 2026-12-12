package clustertest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
	"triegraph/internal/server"
	"triegraph/internal/txn"
)

// M5-1 direct-mode transactions on a real 3-node, 2-partition cluster: the
// coordinator commits across partitions all or nothing, and a reader held
// up by an abandoned transaction's lock resolves it from the primary.

type directCluster struct {
	c      *Cluster
	p      *PDCluster
	r      *cluster.TxnRouter
	coord  *txn.DirectCoordinator
	v1, v2 uint64 // a vertex in partition 1 and one in partition 2
}

func startDirectCluster(t *testing.T) *directCluster {
	t.Helper()
	const parts = 2
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, parts, WithManagedStore(), WithPD(p))
	r := &cluster.TxnRouter{Node: c.Node(1), PD: p.Client()}
	return &directCluster{
		c: c, p: p, r: r,
		coord: txn.NewDirectCoordinator(p.Client(), r, 10_000),
		v1:    ShardBounds(0, parts).Lo + 10,
		v2:    ShardBounds(1, parts).Lo + 10,
	}
}

func (d *directCluster) ts(t *testing.T) uint64 {
	t.Helper()
	ts, err := d.p.Client().Timestamp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

// readAt settles pid at ts on node 1 and reads key there.
func (d *directCluster) readAt(t *testing.T, pid uint32, ts uint64, key []byte) (string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := d.c.Node(1)
	if err := n.Settle(ctx, pid, ts); err != nil {
		t.Fatalf("settle partition %d at %d: %v", pid, ts, err)
	}
	var (
		val   []byte
		found bool
	)
	if err := n.ReadAt(ts, pid, func(x *kv.Txn) error {
		v, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		val, found = v, err == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return string(val), found
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestACrossPartitionTransactionIsAllOrNothing(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	vertex := kv.VertexStubKey(1, d.v1)
	out := kv.AdjOutKey(1, d.v1, 7, d.v2, 0)
	in := kv.AdjInKey(2, d.v2, 7, d.v1, 0)

	tx, err := d.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(1, vertex, []byte("v"))
	tx.Put(1, out, []byte("o"))
	tx.Put(2, in, []byte("i"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rows := []struct {
		pid uint32
		key []byte
		val string
	}{{1, vertex, "v"}, {1, out, "o"}, {2, in, "i"}}
	for _, row := range rows {
		if v, ok := d.readAt(t, row.pid, commitTS-1, row.key); ok {
			t.Errorf("partition %d: %x = %q at commitTS-1, want absent", row.pid, row.key, v)
		}
		if v, ok := d.readAt(t, row.pid, commitTS, row.key); !ok || v != row.val {
			t.Errorf("partition %d: %x = %q (found %v) at commitTS, want %q", row.pid, row.key, v, ok, row.val)
		}
	}
	for _, pid := range []uint32{1, 2} {
		if held := d.c.Node(1).HeldLocks(pid); len(held) != 0 {
			t.Errorf("partition %d still holds %+v after the commit", pid, held)
		}
	}
}

func TestAnExpiredLockIsRolledBackByTheReaderItBlocks(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	k := kv.VertexStubKey(1, d.v1)

	tx, err := d.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(1, k, []byte("old"))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// A coordinator that prewrites and is never heard from again.
	start := d.ts(t)
	muts := []txn.Mutation{{Key: k, Value: []byte("new"), Kind: txn.KindPut}}
	if err := d.r.DirectPrewrite(ctx, 1, muts, nil, nil, nil, nil, k, start, 200); err != nil {
		t.Fatalf("prewrite: %v", err)
	}

	read := d.ts(t)
	if v, ok := d.readAt(t, 1, read, k); !ok || v != "old" {
		t.Errorf("%x = %q (found %v) after resolution, want the old value", k, v, ok)
	}
	if held := d.c.Node(1).HeldLocks(1); len(held) != 0 {
		t.Errorf("partition 1 still holds %+v after settle", held)
	}
	st, _, err := d.r.Status(ctx, k, start)
	if err != nil {
		t.Fatal(err)
	}
	if st != txn.StatusRolledBack {
		t.Errorf("the abandoned transaction's status is %v, want rolled back", st)
	}
}

func TestASecondaryIsRolledForwardFromItsCommittedPrimary(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary := kv.VertexStubKey(1, d.v1)
	secondary := kv.AdjInKey(2, d.v2, 7, d.v1, 0)

	// A coordinator that commits its primary and dies before the secondary.
	start := d.ts(t)
	if err := d.r.DirectPrewrite(ctx, 1,
		[]txn.Mutation{{Key: primary, Value: []byte("p"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, 200); err != nil {
		t.Fatalf("prewrite primary: %v", err)
	}
	if err := d.r.DirectPrewrite(ctx, 2,
		[]txn.Mutation{{Key: secondary, Value: []byte("s"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, 200); err != nil {
		t.Fatalf("prewrite secondary: %v", err)
	}
	commitTS := d.ts(t)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatalf("commit primary: %v", err)
	}

	if v, ok := d.readAt(t, 2, d.ts(t), secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) after settle, want it rolled forward", v, ok)
	}
	if v, ok := d.readAt(t, 2, commitTS, secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) at the recorded commitTS, want it there", v, ok)
	}
	if _, ok := d.readAt(t, 2, commitTS-1, secondary); ok {
		t.Errorf("secondary visible at commitTS-1, want it at commitTS exactly")
	}
	if held := d.c.Node(1).HeldLocks(2); len(held) != 0 {
		t.Errorf("partition 2 still holds %+v after settle", held)
	}
}

// prewriteAcross stages a transaction with its primary in partition 1 and a
// secondary in partition 2, and abandons it.
func (d *directCluster) prewriteAcross(t *testing.T, ttl uint64) (primary, secondary []byte, start uint64) {
	t.Helper()
	ctx := testCtx(t)
	primary = kv.VertexStubKey(1, d.v1)
	secondary = kv.AdjInKey(2, d.v2, 7, d.v1, 0)
	start = d.ts(t)
	if err := d.r.DirectPrewrite(ctx, 1,
		[]txn.Mutation{{Key: primary, Value: []byte("p"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, ttl); err != nil {
		t.Fatalf("prewrite primary: %v", err)
	}
	if err := d.r.DirectPrewrite(ctx, 2,
		[]txn.Mutation{{Key: secondary, Value: []byte("s"), Kind: txn.KindPut}},
		nil, nil, nil, nil,
		primary, start, ttl); err != nil {
		t.Fatalf("prewrite secondary: %v", err)
	}
	return primary, secondary, start
}

func TestAnExpiredSecondaryWithAnUndecidedPrimaryElsewhereIsRolledBack(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, secondary, start := d.prewriteAcross(t, 200)

	if v, ok := d.readAt(t, 2, d.ts(t), secondary); ok {
		t.Errorf("secondary = %q after settle, want the abandoned write rolled back", v)
	}
	st, _, err := d.r.Status(ctx, primary, start)
	if err != nil {
		t.Fatal(err)
	}
	if st != txn.StatusRolledBack {
		t.Errorf("status = %v, want rolled back: the reader decides it at the primary", st)
	}
	for _, pid := range []uint32{1, 2} {
		if held := d.c.Node(1).HeldLocks(pid); len(held) != 0 {
			t.Errorf("partition %d still holds %+v", pid, held)
		}
	}
}

func TestACommittedPrimaryRollsItsSecondaryForwardBeforeTheTTL(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, secondary, start := d.prewriteAcross(t, 60_000)
	commitTS := d.ts(t)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatalf("commit primary: %v", err)
	}

	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := d.c.Node(1).Settle(sctx, 2, d.ts(t)); err != nil {
		t.Fatalf("Settle behind a live secondary whose primary committed: %v", err)
	}
	if v, ok := d.readAt(t, 2, commitTS, secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) at commitTS, want it rolled forward", v, ok)
	}
}

// splitPrimary splits partition 1 at v1, giving v1 to partition 3. PD
// learns of it only when a test heartbeats (reportTopology).
func (d *directCluster) splitPrimary(t *testing.T) {
	t.Helper()
	d.c.SplitPartition(t, 1, 3, d.v1)
}

// The window a stale directory leaves after a split: T's primary has
// committed on partition 1, its secondary lock on partition 2 is still
// held, and partition 1 splits below the primary, which takes T's decision
// to partition 3. PD has not heard. A reader held up by the secondary asks
// partition 1, which holds neither lock nor record any more; that must not
// read as rolled back, or half of an acknowledged transaction is undone.
func TestASplitBelowACommittedPrimaryDoesNotRollBackItsSecondary(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, secondary, start := d.prewriteAcross(t, 200)
	commitTS := d.ts(t)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, commitTS); err != nil {
		t.Fatalf("commit primary: %v", err)
	}
	d.splitPrimary(t)
	time.Sleep(300 * time.Millisecond) // past the TTL: a resolver may decide

	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := d.c.Node(1).Settle(sctx, 2, d.ts(t)); err == nil {
		t.Errorf("Settle succeeded while nobody can know where the primary is; want it to wait")
	}
	if held := d.c.Node(1).HeldLocks(2); len(held) != 1 {
		t.Errorf("partition 2 holds %+v, want the secondary's lock untouched", held)
	}

	reportTopology(t, d.c, d.p, 1, 2, 3)
	if v, ok := d.readAt(t, 2, d.ts(t), secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) once PD knows the split, want it rolled forward", v, ok)
	}
	if v, ok := d.readAt(t, 2, commitTS, secondary); !ok || v != "s" {
		t.Errorf("secondary = %q (found %v) at commitTS, want it there", v, ok)
	}
	moved := kv.VertexStubKey(3, d.v1)
	if v, ok := d.readAt(t, 3, d.ts(t), moved); !ok || v != "p" {
		t.Errorf("primary row = %q (found %v) in the child, want p", v, ok)
	}
}

// lostReplyRouter applies the primary's first commit, splits its partition
// below it, and then reports the reply lost.
type lostReplyRouter struct {
	txn.DirectRouter
	once  sync.Once
	after func()
}

func (l *lostReplyRouter) DirectCommit(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) error {
	err := l.DirectRouter.DirectCommit(ctx, pid, keys, primary, startTS, commitTS)
	if primary && err == nil {
		l.once.Do(func() {
			l.after()
			err = errors.New("reply lost")
		})
	}
	return err
}

func TestAPrimaryCommitWhoseReplyWasLostIsRetriedWhereThePrimaryMoved(t *testing.T) {
	for _, primaryMoves := range []bool{true, false} {
		t.Run(fmt.Sprintf("primary moves=%v", primaryMoves), func(t *testing.T) {
			d := startDirectCluster(t)
			ctx, cancel := context.WithTimeout(testCtx(t), 30*time.Second)
			// The reporter below is joined before the cluster stops
			// (cleanups run last-registered first): it reads the
			// cluster's node map, which Stop clears.
			var reporter sync.WaitGroup
			t.Cleanup(func() { cancel(); reporter.Wait() })
			lost := &lostReplyRouter{DirectRouter: d.r, after: func() {
				d.splitPrimary(t)
				reporter.Go(func() {
					// PD hears of it only while the coordinator is retrying.
					// Repeatedly: the first may come before the child leads.
					for ctx.Err() == nil {
						time.Sleep(500 * time.Millisecond)
						for _, n := range d.c.Nodes() {
							_ = n.ReportToPD(ctx, d.p.Client())
						}
					}
				})
			}}
			coord := txn.NewDirectCoordinator(d.p.Client(), lost, 10_000)
			tx, err := coord.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Partition 1's share straddles the split; the smallest key is
			// the primary.
			stays, moves := d.v1-5, d.v1
			owner := moves
			if !primaryMoves {
				owner = stays
			}
			tx.Put(1, kv.AdjOutKey(1, owner, 7, d.v2, 0), []byte("o")) // the primary
			tx.Put(1, kv.VertexStubKey(1, moves), []byte("p"))
			tx.Put(1, kv.VertexStubKey(1, stays), []byte("q"))
			in := kv.AdjInKey(2, d.v2, 7, owner, 0)
			tx.Put(2, in, []byte("s"))
			if _, err := tx.Commit(ctx); err != nil {
				t.Fatalf("Commit = %v, want the committed transaction found committed", err)
			}
			reportTopology(t, d.c, d.p, 1, 2, 3)
			for _, row := range []struct {
				pid uint32
				key []byte
				val string
			}{{3, kv.VertexStubKey(3, moves), "p"}, {1, kv.VertexStubKey(1, stays), "q"}, {2, in, "s"}} {
				if v, ok := d.readAt(t, row.pid, d.ts(t), row.key); !ok || v != row.val {
					t.Errorf("partition %d: %x = %q (found %v), want %q", row.pid, row.key, v, ok, row.val)
				}
			}
		})
	}
}

// A CALL reads one moment, as a query does: a fragment opened at a
// timestamp waits for what could still commit below it, and what lands
// after is not in it, however many supersteps later it looks.
func TestAFragmentReadsAtItsTimestamp(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	primary, _, start := d.prewriteAcross(t, 60_000)
	if err := d.r.DirectCommit(ctx, 1, [][]byte{primary}, true, start, d.ts(t)); err != nil {
		t.Fatalf("commit primary: %v", err)
	}
	// The other half is committed and not landed: partition 2 has its lock.
	n, ts := d.c.Node(1), d.ts(t)
	src := exec.NewKVCursorSource(n.Store(), server.FragmentTS(n, ts), 2, []uint16{7})
	defer src.Close()
	frag, err := server.OpenFragment(ctx, n, src, pie.PartitionID(2), ts, noRouteResolver{})
	if err != nil {
		t.Fatal(err)
	}
	var in []uint64
	frag.Graph().InNeighbors(d.v2, func(w uint64) bool { in = append(in, w); return true })
	if !slices.Equal(in, []uint64{d.v1}) {
		t.Errorf("in-neighbours of %d = %v, want [%d]: half of a commit below the read", d.v2, in, d.v1)
	}

	count := func() (n int) {
		frag.Vertices(func(uint64) bool { n++; return true })
		return n
	}
	before := count()
	if err := d.c.Leader(2).Write(ctx, 2, func(x *kv.Txn) error {
		return x.CreateVertex(2, d.v2+1, []uint16{9})
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.Settle(ctx, 2, d.ts(t)); err != nil {
		t.Fatal(err)
	}
	if after := count(); after != before {
		t.Errorf("the fragment held %d vertices and now holds %d", before, after)
	}
	if err := frag.Err(); err != nil {
		t.Error(err)
	}
}

package clustertest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

// The Cypher bank's loss, without the nemesis: accounts created by Cypher
// on a managed store, a split that gives some of them to a new partition,
// and a merge that takes them back. After each, every account must still
// be found by a label scan and by its external id, holding what was
// written to it.

func splitLabelsCluster(t *testing.T) (*Cluster, *PDCluster) {
	t.Helper()
	ranges := []kv.VIDRange{{Lo: 0, Hi: 256}, {Lo: 256, Hi: ^uint64(0)}}
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapRanges(ranges, nil)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, 2, WithManagedStore(), WithPD(p), WithRanges(ranges))
	return c, p
}

// reportTopology heartbeats every node until PD's directory lists want.
func reportTopology(t *testing.T, c *Cluster, p *PDCluster, want ...uint32) {
	t.Helper()
	slices.Sort(want)
	Eventually(t, fmt.Sprintf("PD's directory to list partitions %v", want), func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, n := range c.Nodes() {
			_ = n.ReportToPD(ctx, p.Client())
		}
		p.Client().InvalidateDirectory()
		dir, err := p.Client().Directory(ctx)
		if err != nil {
			return false
		}
		var got []uint32
		for pid, pm := range dir.Partitions {
			if !pm.Range.Empty() {
				got = append(got, pid)
			}
		}
		slices.Sort(got)
		return slices.Equal(got, want)
	})
}

func bankTx(t *testing.T, c *Cluster, p *PDCluster, node uint64) *server.ClusterTx {
	t.Helper()
	d, err := server.NewDistributed(c.Node(node), p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := d.BeginTx(testCtx(t))
	if err != nil {
		t.Fatalf("begin on node %d: %v", node, err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// accountsByScan reads every account with a label scan, in a transaction
// and through the read-only engine, and fails unless both agree.
func accountsByScan(t *testing.T, c *Cluster, p *PDCluster) map[int64]int64 {
	t.Helper()
	tx := bankTx(t, c, p, 1)
	rows := txRun(t, tx, "MATCH (a:Account) RETURN a.id, a.balance", nil)
	_ = tx.Rollback(testCtx(t))
	out := map[int64]int64{}
	for _, r := range rows {
		id, _ := r[0].(int64)
		bal, _ := r[1].(int64)
		out[id] = bal
	}
	ro := c.Query(t, p, 1, false, "MATCH (a:Account) RETURN a.id")
	if len(ro) != len(out) {
		t.Errorf("the read-only engine's label scan found %d accounts, the transaction's %d", len(ro), len(out))
	}
	return out
}

func accountByID(t *testing.T, c *Cluster, p *PDCluster, id int64) (int64, bool) {
	t.Helper()
	tx := bankTx(t, c, p, 1)
	defer func() { _ = tx.Rollback(testCtx(t)) }()
	rows := txRun(t, tx, "MATCH (a:Account {id: $id}) RETURN a.balance", map[string]any{"id": id})
	if len(rows) != 1 {
		return 0, false
	}
	bal, _ := rows[0][0].(int64)
	return bal, true
}

func checkAccounts(t *testing.T, c *Cluster, p *PDCluster, when string, want map[int64]int64) {
	t.Helper()
	got := accountsByScan(t, c, p)
	var missing []int64
	for id, bal := range want {
		g, ok := got[id]
		if !ok {
			missing = append(missing, id)
			continue
		}
		if g != bal {
			t.Errorf("%s: account %d holds %d by the label scan, want %d", when, id, g, bal)
		}
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	if len(missing) > 0 {
		t.Errorf("%s: the label scan does not find accounts %v (%d of %d found)",
			when, missing, len(got), len(want))
	}
	for id, bal := range want {
		g, ok := accountByID(t, c, p, id)
		if !ok {
			t.Errorf("%s: account %d not found by its id", when, id)
		} else if g != bal {
			t.Errorf("%s: account %d holds %d by its id, want %d", when, id, g, bal)
		}
	}
}

// accountVIDs reads each account's vertex id from partition 1's label
// index (the accounts are created there).
func accountVIDs(t *testing.T, c *Cluster) []uint64 {
	t.Helper()
	var vids []uint64
	if err := c.Node(1).Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(1, kv.TagVertexStub), func(k, _ []byte) error {
			vid, _ := kv.OwnerVID(k)
			vids = append(vids, vid)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return vids
}

func TestM5CypherAccountsSurviveASplitAndAMerge(t *testing.T) {
	c, p := splitLabelsCluster(t)
	const accounts = 16
	want := map[int64]int64{}
	for i := range int64(accounts) {
		tx := bankTx(t, c, p, 1)
		txRun(t, tx, "MERGE (a:Account {id: $id}) ON CREATE SET a.balance = $b",
			map[string]any{"id": i, "b": int64(1000)})
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("create account %d: %v", i, err)
		}
		want[i] = 1000
	}
	checkAccounts(t, c, p, "before the split", want)

	vids := accountVIDs(t, c)
	if len(vids) != accounts {
		t.Fatalf("partition 1 holds %d vertices, want %d", len(vids), accounts)
	}
	slices.Sort(vids)
	at := vids[accounts/2]
	c.SplitPartition(t, 1, 3, at)
	reportTopology(t, c, p, 1, 2, 3)
	checkAccounts(t, c, p, fmt.Sprintf("after the split at %d", at), want)

	// Transfers on both sides of the cut, by id.
	transfer := func(from, to, amount int64) {
		t.Helper()
		tx := bankTx(t, c, p, 1)
		rows := txRun(t, tx, "MATCH (a:Account {id: $from}), (b:Account {id: $to}) "+
			"SET a.balance = a.balance - $amount, b.balance = b.balance + $amount "+
			"RETURN a.balance, b.balance",
			map[string]any{"from": from, "to": to, "amount": amount})
		if len(rows) != 1 {
			t.Fatalf("transfer %d->%d matched %d rows", from, to, len(rows))
		}
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("transfer %d->%d: %v", from, to, err)
		}
		want[from] -= amount
		want[to] += amount
	}
	transfer(0, accounts-1, 7)
	transfer(accounts-2, 1, 5)
	transfer(accounts-3, accounts-4, 3)
	checkAccounts(t, c, p, "after transfers across the split", want)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.OnLeader(t, 1, func(l *cluster.Node) error { return l.Merge(ctx, 1, 3) }); err != nil {
		t.Fatalf("merge partition 3 into 1: %v", err)
	}
	reportTopology(t, c, p, 1, 2)
	checkAccounts(t, c, p, "after the merge", want)
	transfer(accounts-1, 2, 11)
	checkAccounts(t, c, p, "after a transfer after the merge", want)
}

// The external-id dictionary is kept with each vertex's partition. A
// split hands half the accounts to a new partition and a merge then
// retires the partition that CREATED them, as the donor: every account,
// on both sides of the cut, must still be found by its id.
func TestM5CypherAccountsSurviveTheirCreatorMergingAway(t *testing.T) {
	c, p := splitLabelsCluster(t)
	const accounts = 16
	want := map[int64]int64{}
	for i := range int64(accounts) {
		tx := bankTx(t, c, p, 1)
		txRun(t, tx, "MERGE (a:Account {id: $id}) ON CREATE SET a.balance = $b",
			map[string]any{"id": i, "b": int64(1000)})
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("create account %d: %v", i, err)
		}
		want[i] = 1000
	}
	vids := accountVIDs(t, c)
	slices.Sort(vids)
	at := vids[accounts/2]
	c.SplitPartition(t, 1, 3, at)
	reportTopology(t, c, p, 1, 2, 3)
	checkAccounts(t, c, p, fmt.Sprintf("after the split at %d", at), want)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.WaitForLeader(t, 3)
	if err := c.OnLeader(t, 3, func(l *cluster.Node) error { return l.Merge(ctx, 3, 1) }); err != nil {
		t.Fatalf("merge partition 1 into 3: %v", err)
	}
	reportTopology(t, c, p, 2, 3)
	checkAccounts(t, c, p, "after the creator merged away", want)
}

// driverRun runs q in fresh transactions on node 1 as the Neo4j driver
// does: a transient error is retried with a new transaction, anything
// else fails the test.
func driverRun(t *testing.T, c *Cluster, p *PDCluster, q string, params map[string]any) [][]any {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tx := bankTx(t, c, p, 1)
		rows, err := txTry(tx, q, params)
		_ = tx.Rollback(testCtx(t))
		if err == nil {
			return rows
		}
		if !errors.Is(err, exec.ErrTransient) || time.Now().After(deadline) {
			t.Fatalf("%s: %v", q, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Run 2's loss: a reader whose directory predates a split. The split has
// applied on every replica, but PD hears of it only from the new
// partition's leader's next heartbeat, and a node serves its cached
// directory meanwhile. A read at a timestamp after the split, routed by
// the directory from before it, finds the moved vertices tombstoned in the
// parent and never asks the child. It must not answer short: the reader
// retries (a transient error) until its directory knows the child.
func TestM5AReadRoutedByADirectoryOlderThanItsSnapshotIsNotShort(t *testing.T) {
	c, p := splitLabelsCluster(t)
	const accounts = 16
	for i := range int64(accounts) {
		tx := bankTx(t, c, p, 1)
		txRun(t, tx, "MERGE (a:Account {id: $id}) ON CREATE SET a.balance = $b",
			map[string]any{"id": i, "b": int64(1000)})
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("create account %d: %v", i, err)
		}
	}
	vids := accountVIDs(t, c)
	slices.Sort(vids)
	// The node's directory is cached now, from before the split.
	if rows := driverRun(t, c, p, "MATCH (a:Account) RETURN a.id", nil); len(rows) != accounts {
		t.Fatalf("before the split the scan found %d accounts, want %d", len(rows), accounts)
	}
	c.SplitPartition(t, 1, 3, vids[accounts/2])
	// PD hears of it a little later, as from a heartbeat.
	defer reportLater(c, p)()

	if rows := driverRun(t, c, p, "MATCH (a:Account) RETURN a.id", nil); len(rows) != accounts {
		t.Errorf("after the split the scan found %d accounts, want %d: a short read", len(rows), accounts)
	}
	moved := int64(accounts - 1) // created last, so above the cut
	if rows := driverRun(t, c, p, "MATCH (a:Account {id: $id}) RETURN a.balance",
		map[string]any{"id": moved}); len(rows) != 1 {
		t.Errorf("after the split account %d was found %d times by its id, want once", moved, len(rows))
	}
}

// queryRetrying runs q through Distributed.Run on node 1, outside any
// transaction, retrying a transient error as a client would.
func queryRetrying(t *testing.T, c *Cluster, p *PDCluster, q string) [][]any {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		d, err := server.NewDistributed(c.Node(1), p.Client(), server.DistributedOptions{})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := func() ([][]any, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			res, err := d.Run(ctx, q, nil)
			if err != nil {
				return nil, err
			}
			defer res.Close()
			var rows [][]any
			for res.Next() {
				rows = append(rows, slices.Clone(res.Row()))
			}
			return rows, res.Err()
		}()
		if err == nil {
			return rows
		}
		if !errors.Is(err, exec.ErrTransient) || time.Now().After(deadline) {
			t.Fatalf("%s: %v", q, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitLabelVisible waits until node id's own replica of pid holds n
// vertices with label. A write returns once its proposer has applied it,
// and an unmanaged query reads the local replica at latest with nothing to
// settle, so a scan on a follower can run before the follower applies.
func waitLabelVisible(t *testing.T, c *Cluster, id uint64, pid uint32, label uint16, n int) {
	t.Helper()
	Eventually(t, fmt.Sprintf("node %d sees partition %d's %d vertices", id, pid, n), func() bool {
		vs, err := c.Node(id).LabelVertices(0, pid, label)
		return err == nil && len(vs) == n
	})
}

// The same stale-directory short read, through Distributed.Run: the
// non-transactional engine (unmanaged Bolt, and internal callers on a
// managed store). A split PD has not heard of yet, then a label scan.
func testDistributedRunAfterAnUnreportedSplit(t *testing.T, managed bool) {
	ranges := []kv.VIDRange{{Lo: 0, Hi: 256}, {Lo: 256, Hi: ^uint64(0)}}
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapRanges(ranges, nil)); err != nil {
		t.Fatal(err)
	}
	opts := []Option{WithPD(p), WithRanges(ranges)}
	if managed {
		opts = append(opts, WithManagedStore())
	}
	c := Start(t, 3, 2, opts...)
	var label uint16
	for _, nd := range c.Nodes() {
		cat, err := catalog.Open(nd.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if label, err = cat.EnsureLabel("Account"); err != nil {
			t.Fatal(err)
		}
	}
	const n = 16
	if err := c.OnLeader(t, 1, func(l *cluster.Node) error {
		return l.Write(ctx, 1, func(x *kv.Txn) error {
			for v := uint64(10); v < 10+n; v++ {
				if err := x.CreateVertex(1, v, []uint16{label}); err != nil {
					return err
				}
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	waitLabelVisible(t, c, 1, 1, label, n)
	// The directory is cached now, from before the split.
	if rows := queryRetrying(t, c, p, "MATCH (a:Account) RETURN a"); len(rows) != n {
		t.Fatalf("before the split the scan found %d vertices, want %d", len(rows), n)
	}
	c.SplitPartition(t, 1, 3, 10+n/2)
	defer reportLater(c, p)()
	if rows := queryRetrying(t, c, p, "MATCH (a:Account) RETURN a"); len(rows) != n {
		t.Errorf("after the split the scan found %d vertices, want %d: a short read", len(rows), n)
	}
}

func TestM5DistributedRunAfterAnUnreportedSplitIsNotShortManaged(t *testing.T) {
	testDistributedRunAfterAnUnreportedSplit(t, true)
}

func TestM5DistributedRunAfterAnUnreportedSplitIsNotShortUnmanaged(t *testing.T) {
	testDistributedRunAfterAnUnreportedSplit(t, false)
}

// An unmanaged store has no snapshot to pin the topology to, so
// Distributed.Run checks the directory again after the last row: a split
// that lands after the query compiled and before it drained must end the
// result in a transient error (the client retries with a fresh directory),
// not in a success whose rows were routed by a directory from another
// topology.
func TestM5AnUnmanagedRunRefusesASplitDuringTheQuery(t *testing.T) {
	ranges := []kv.VIDRange{{Lo: 0, Hi: 256}, {Lo: 256, Hi: ^uint64(0)}}
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapRanges(ranges, nil)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, 2, WithPD(p), WithRanges(ranges))
	var label uint16
	for _, nd := range c.Nodes() {
		cat, err := catalog.Open(nd.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if label, err = cat.EnsureLabel("Account"); err != nil {
			t.Fatal(err)
		}
	}
	const n = 16
	if err := c.OnLeader(t, 1, func(l *cluster.Node) error {
		return l.Write(ctx, 1, func(x *kv.Txn) error {
			for v := uint64(10); v < 10+n; v++ {
				if err := x.CreateVertex(1, v, []uint16{label}); err != nil {
					return err
				}
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	waitLabelVisible(t, c, 1, 1, label, n)
	// Caches the directory and proves the query runs clean without a split.
	if rows := queryRetrying(t, c, p, "MATCH (a:Account) RETURN a"); len(rows) != n {
		t.Fatalf("before the split the scan found %d vertices, want %d", len(rows), n)
	}

	d, err := server.NewDistributed(c.Node(1), p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := d.Run(ctx, "MATCH (a:Account) RETURN a", nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	defer res.Close()
	if !res.Next() {
		t.Fatalf("no first row: %v", res.Err())
	}
	// Compiled, first row out: the topology changes now, and PD is not told.
	// A split publishes the child before it narrows the parent, so wait for
	// the parent's record too: that is what the post-check compares.
	at := uint64(10 + n/2)
	c.SplitPartition(t, 1, 3, at)
	Eventually(t, "partition 1 narrowed on every replica", func() bool {
		for _, nd := range c.Nodes() {
			if r, err := nd.Range(1); err != nil || r.Hi != at {
				return false
			}
		}
		return true
	})
	for res.Next() {
	}
	if err := res.Err(); !errors.Is(err, exec.ErrTransient) {
		t.Fatalf("a query during which its partition split ended with %v, want exec.ErrTransient", err)
	}
}

// readOnlyRetrying runs q in fresh READ-ONLY transactions on node 1 (as a
// Bolt read session does), retrying a transient error as the driver would.
func readOnlyRetrying(t *testing.T, c *Cluster, p *PDCluster, q string, params map[string]any) [][]any {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		d, err := server.NewDistributed(c.Node(1), p.Client(), server.DistributedOptions{})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := func() ([][]any, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			tx, err := d.Begin(ctx, true)
			if err != nil {
				return nil, err
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			res, err := tx.Run(ctx, q, params)
			if err != nil {
				return nil, err
			}
			var rows [][]any
			for res.Next() {
				rows = append(rows, slices.Clone(res.Row()))
			}
			return rows, res.Err()
		}()
		if err == nil {
			return rows
		}
		if !errors.Is(err, exec.ErrTransient) || time.Now().After(deadline) {
			t.Fatalf("%s: %v", q, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A partition merged away keeps its rows, readable, for the donor
// retention window, and has no range record from the merge on. A reader
// whose directory predates the merge must not read the donor's state at
// its seal: here the donor's pid is the lower, so a seek by id walks it
// first and stops there, never reaching the acceptor that holds the
// balance written since.
func TestM5AReadByADirectoryFromBeforeAMergeIsNotStale(t *testing.T) {
	c, p := splitLabelsCluster(t)
	const accounts = 16
	for i := range int64(accounts) {
		tx := bankTx(t, c, p, 1)
		txRun(t, tx, "MERGE (a:Account {id: $id}) ON CREATE SET a.balance = $b",
			map[string]any{"id": i, "b": int64(1000)})
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("create account %d: %v", i, err)
		}
	}
	vids := accountVIDs(t, c)
	slices.Sort(vids)
	c.SplitPartition(t, 1, 3, vids[accounts/2])
	reportTopology(t, c, p, 1, 2, 3)
	c.WaitForLeader(t, 3)
	// Account 0 lives in partition 1; the directory caches 1 and 3 now.
	const q = "MATCH (a:Account {id: 0}) RETURN a.balance"
	if rows := readOnlyRetrying(t, c, p, q, nil); len(rows) != 1 || rows[0][0] != int64(1000) {
		t.Fatalf("before the merge account 0 = %v, want [[1000]]", rows)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.OnLeader(t, 3, func(l *cluster.Node) error { return l.Merge(ctx, 3, 1) }); err != nil {
		t.Fatalf("merge partition 1 into 3: %v", err)
	}
	// A write to account 0 in the acceptor, which the stale directory
	// does not route to.
	cat, err := catalog.Open(c.Leader(3).Store(), 3)
	if err != nil {
		t.Fatal(err)
	}
	balance, ok := cat.PropID("balance")
	if !ok {
		t.Fatal("no balance property in the acceptor's catalog")
	}
	if err := c.OnLeader(t, 3, func(l *cluster.Node) error {
		return l.Write(ctx, 3, func(x *kv.Txn) error {
			return x.Set(kv.VertexPropKey(3, vids[0], balance), exec.EncodeValue(exec.Int(1234)))
		})
	}); err != nil {
		t.Fatal(err)
	}
	defer reportLater(c, p)()
	if rows := readOnlyRetrying(t, c, p, q, nil); len(rows) != 1 || rows[0][0] != int64(1234) {
		t.Errorf("after the merge account 0 = %v, want [[1234]]: a stale read from the retired donor", rows)
	}
}

// A node's engine outlives the partition it started on. Once that one has
// merged away, or filled its range, a CREATE takes its id from another the
// node hosts.
func TestM5CreateOutlivesTheEnginesFirstPartition(t *testing.T) {
	c, p := splitLabelsCluster(t)
	eng, err := server.NewDistributed(c.Node(1), p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	n := int64(0)
	create := func(what string) {
		t.Helper()
		for range 5 {
			n++
			deadline := time.Now().Add(20 * time.Second)
			for {
				tx, err := eng.BeginTx(testCtx(t))
				if err == nil {
					if _, err = txTry(tx, "CREATE (:Account {id: $id, balance: 1})", map[string]any{"id": n}); err == nil {
						err = tx.Commit(testCtx(t))
					}
					_ = tx.Rollback(testCtx(t))
				}
				if err == nil {
					break
				}
				retry := errors.Is(err, exec.ErrTransient) || errors.Is(err, exec.ErrConflict)
				if !retry || time.Now().After(deadline) {
					t.Fatalf("CREATE %s: %v", what, err)
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
	}
	create("before any change")
	vids := accountVIDs(t, c)
	slices.Sort(vids)

	// Partition 1 is left with a range it has issued all of.
	c.SplitPartition(t, 1, 3, vids[2])
	reportTopology(t, c, p, 1, 2, 3)
	create("with the first partition's range full")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.WaitForLeader(t, 3)
	if err := c.OnLeader(t, 3, func(l *cluster.Node) error { return l.Merge(ctx, 3, 1) }); err != nil {
		t.Fatalf("merge partition 1 into 3: %v", err)
	}
	reportTopology(t, c, p, 2, 3)
	create("with the first partition merged away")
	want := map[int64]int64{}
	for i := int64(1); i <= n; i++ {
		want[i] = 1
	}
	checkAccounts(t, c, p, "after every CREATE", want)
}

// An id a transaction checked for in every partition's dictionary is
// checked against the partitions there are when it commits: a split since
// its start makes one it never asked, and the commit is refused.
func TestM5AnExternalIDCheckDoesNotMissASplit(t *testing.T) {
	w := startWriteCluster(t)
	var at uint64
	for off := uint64(10); off < 14; off++ {
		at = w.seed(t, 1, off, w.person, nil)
	}
	// Written in partition 2 only; partition 1 is only asked about the id.
	w.seed(t, 2, 10, w.counter, map[uint16]exec.Value{w.n: exec.Int(0)})
	eng, err := server.NewDistributed(w.c.Node(1), w.p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := eng.BeginTx(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	txRun(t, tx, "MATCH (c:Counter) SET c.id = 7", nil)
	w.c.SplitPartition(t, 1, 3, at)
	if err := tx.Commit(testCtx(t)); !errors.Is(err, exec.ErrConflict) {
		t.Fatalf("commit after a split of a partition it asked = %v, want a conflict", err)
	}
}

// reportLater has every node report to PD from 2 s on, and again every
// 250 ms, until the returned stop is called: a split or merge PD hears of
// a little later, as from the heartbeat loop the harness does not run.
// It reports again, as that loop does, because one report can fail under
// load, and a test that reported once would then wait on a directory that
// is never refreshed.
func reportLater(c *Cluster, p *PDCluster) (stop func()) {
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		wait := 2 * time.Second
		for {
			select {
			case <-done:
				return
			case <-time.After(wait):
			}
			wait = 250 * time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			for _, n := range c.Nodes() {
				_ = n.ReportToPD(ctx, p.Client())
			}
			cancel()
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

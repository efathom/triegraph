package clustertest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

// M5-1 Cypher write transactions across partitions: a ClusterTx buffers its
// writes by partition and commits them through the direct coordinator.
//
// The placement is the read gate's: partition 1 on every node, partition 2
// on node 2 alone. A transaction on node 1 therefore reads partition 2
// through the expansion RPCs, its own writes there laid over what comes
// back, and a transaction on node 2 reads it locally.

type writeCluster struct {
	c *Cluster
	p *PDCluster
	// person/counter are label ids, name/n property ids, knows an edge type.
	person, counter uint16
	name, n         uint16
	knows           uint16
}

func startWriteCluster(t *testing.T) *writeCluster {
	t.Helper()
	c, p := readGateCluster(t)
	w := &writeCluster{c: c, p: p}
	for _, nd := range c.Nodes() {
		cat, err := catalog.Open(nd.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		ensure := func(f func(string) (uint16, error), s string) uint16 {
			id, err := f(s)
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		w.person = ensure(cat.EnsureLabel, "Person")
		w.counter = ensure(cat.EnsureLabel, "Counter")
		w.name = ensure(cat.EnsureProp, "name")
		w.n = ensure(cat.EnsureProp, "n")
		w.knows = ensure(cat.EnsureEdgeType, "KNOWS")
	}
	return w
}

// seed writes a committed vertex straight into partition pid (a Go-API
// writer, not a transaction) and returns its id.
func (w *writeCluster) seed(t *testing.T, pid uint32, off uint64, label uint16, props map[uint16]exec.Value) uint64 {
	t.Helper()
	vid := ShardBounds(int(pid-1), 2).Lo + off
	if err := w.c.Leader(pid).Write(testCtx(t), pid, func(x *kv.Txn) error {
		if err := x.CreateVertex(pid, vid, []uint16{label}); err != nil {
			return err
		}
		for p, v := range props {
			if err := x.Set(kv.VertexPropKey(pid, vid, p), exec.EncodeValue(v)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return vid
}

func (w *writeCluster) engine(t *testing.T, node uint64) *server.Distributed {
	t.Helper()
	d, err := server.NewDistributed(w.c.Node(node), w.p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func (w *writeCluster) begin(t *testing.T, node uint64) *server.ClusterTx {
	t.Helper()
	tx, err := w.engine(t, node).BeginTx(testCtx(t))
	if err != nil {
		t.Fatalf("begin on node %d: %v", node, err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// txRun runs one statement in tx and drains it, failing the test on error.
func txRun(t *testing.T, tx *server.ClusterTx, q string, params map[string]any) [][]any {
	t.Helper()
	rows, err := txTry(tx, q, params)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return rows
}

func txTry(tx *server.ClusterTx, q string, params map[string]any) ([][]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := tx.Run(ctx, q, params)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows [][]any
	for res.Next() {
		rows = append(rows, slices.Clone(res.Row()))
	}
	return rows, res.Err()
}

// query runs a read on node outside any transaction.
func (w *writeCluster) query(t *testing.T, node uint64, q string) [][]any {
	t.Helper()
	return w.c.Query(t, w.p, node, false, q)
}

// names collects column 0 of rows as sorted strings.
func names(rows [][]any) []string {
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r[0]))
	}
	sort.Strings(out)
	return out
}

// adjacency lists the raw adjacency rows held by vid's partition for vid,
// read on node 2, which hosts both partitions.
func (w *writeCluster) adjacency(t *testing.T, pid uint32, vid uint64) []string {
	t.Helper()
	n := w.c.Node(2)
	ts, err := w.p.Client().Timestamp(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Settle(testCtx(t), pid, ts); err != nil {
		t.Fatal(err)
	}
	var out []string
	if err := n.ReadAt(ts, pid, func(x *kv.Txn) error {
		return x.VertexEdges(pid, vid, func(out_ bool, et uint16, other, seq uint64) error {
			out = append(out, fmt.Sprintf("out=%v et=%d other=%d", out_, et, other))
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestM5ACypherTransactionSpanningPartitionsCommitsAtomically(t *testing.T) {
	w := startWriteCluster(t)
	b := w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})

	// Node 1 hosts partition 1 only: the new vertex and the edge's out-half
	// land there, the in-half on partition 2, remote.
	tx := w.begin(t, 1)
	txRun(t, tx, "MATCH (b:Person {name: 'b'}) CREATE (a:Person {name: 'a'})-[:KNOWS]->(b)", nil)
	if got := w.query(t, 1, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name"); len(got) != 0 {
		t.Fatalf("an uncommitted edge is visible: %v", got)
	}
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for _, node := range []uint64{1, 2} {
		if got := names(w.query(t, node, "MATCH (a:Person)-[:KNOWS]->(b:Person {name: 'b'}) RETURN a.name")); !slices.Equal(got, []string{"a"}) {
			t.Errorf("node %d: out-half: %v, want [a]", node, got)
		}
		if got := names(w.query(t, node, "MATCH (b:Person {name: 'b'})<-[:KNOWS]-(a) RETURN a.name")); !slices.Equal(got, []string{"a"}) {
			t.Errorf("node %d: in-half: %v, want [a]", node, got)
		}
	}
	if in := w.adjacency(t, 2, b); len(in) != 1 {
		t.Errorf("partition 2 holds %v for b, want the one in-half", in)
	}

	// A rolled-back transaction leaves nothing on either partition.
	rb := w.begin(t, 1)
	txRun(t, rb, "MATCH (b:Person {name: 'b'}) CREATE (:Person {name: 'gone'})-[:KNOWS]->(b)", nil)
	if err := rb.Rollback(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := names(w.query(t, 1, "MATCH (a:Person) RETURN a.name")); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("after a rollback: %v, want [a b]", got)
	}
	if in := w.adjacency(t, 2, b); len(in) != 1 {
		t.Errorf("after a rollback partition 2 holds %v for b, want the one in-half", in)
	}

	// DETACH DELETE removes the in-half on the remote partition too.
	del := w.begin(t, 1)
	txRun(t, del, "MATCH (a:Person {name: 'a'}) DETACH DELETE a", nil)
	if err := del.Commit(testCtx(t)); err != nil {
		t.Fatalf("commit delete: %v", err)
	}
	if in := w.adjacency(t, 2, b); len(in) != 0 {
		t.Errorf("after DETACH DELETE partition 2 holds %v for b, want nothing", in)
	}
	if got := names(w.query(t, 2, "MATCH (a:Person) RETURN a.name")); !slices.Equal(got, []string{"b"}) {
		t.Errorf("after the delete: %v, want [b]", got)
	}
}

func TestReadYourWritesOnARemotePartition(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	w.seed(t, 2, 11, w.person, map[uint16]exec.Value{w.name: exec.Str("c")})

	tx := w.begin(t, 1)
	txRun(t, tx, "MATCH (b:Person {name: 'b'}) SET b.n = 5, b:Counter", nil)
	txRun(t, tx, "MATCH (b:Person {name: 'b'}), (c:Person {name: 'c'}) CREATE (b)-[:KNOWS {w: 2}]->(c)", nil)
	txRun(t, tx, "MATCH (c:Person {name: 'c'}) DETACH DELETE c", nil)
	txRun(t, tx, "CREATE (:Person {name: 'd'})", nil)

	if got := txRun(t, tx, "MATCH (b:Person {name: 'b'}) RETURN b.n", nil); len(got) != 1 || got[0][0] != int64(5) {
		t.Errorf("property on the remote vertex: %v, want [[5]]", got)
	}
	if got := names(txRun(t, tx, "MATCH (n:Counter) RETURN n.name", nil)); !slices.Equal(got, []string{"b"}) {
		t.Errorf("label scan over the remote partition: %v, want [b]", got)
	}
	if got := names(txRun(t, tx, "MATCH (n:Person) RETURN n.name", nil)); !slices.Equal(got, []string{"b", "d"}) {
		t.Errorf("label scan after a delete and a create: %v, want [b d]", got)
	}
	if got := names(txRun(t, tx, "MATCH (n) RETURN n.name", nil)); !slices.Equal(got, []string{"b", "d"}) {
		t.Errorf("unlabelled scan: %v, want [b d]", got)
	}
	// The edge to c went with c; its out-half on b's partition is gone in
	// this transaction's view as well.
	if got := txRun(t, tx, "MATCH (b:Person {name: 'b'})-[r:KNOWS]->(x) RETURN r.w", nil); len(got) != 0 {
		t.Errorf("an edge to a deleted vertex: %v", got)
	}
	txRun(t, tx, "MATCH (b:Person {name: 'b'}), (d:Person {name: 'd'}) CREATE (d)-[:KNOWS {w: 3}]->(b)", nil)
	if got := txRun(t, tx, "MATCH (b:Person {name: 'b'})<-[r:KNOWS]-(x) RETURN x.name, r.w", nil); len(got) != 1 ||
		got[0][0] != "d" || got[0][1] != int64(3) {
		t.Errorf("relationship variable over the remote in-half: %v, want [[d 3]]", got)
	}

	// Nobody else sees any of it before the commit.
	if got := names(w.query(t, 1, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"b", "c"}) {
		t.Errorf("another session sees %v before the commit, want [b c]", got)
	}
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := names(w.query(t, 2, "MATCH (n:Counter) WHERE n.n = 5 RETURN n.name")); !slices.Equal(got, []string{"b"}) {
		t.Errorf("after the commit: %v, want [b]", got)
	}
}

func TestDeleteConflictsWithAConcurrentEdgeCreate(t *testing.T) {
	w := startWriteCluster(t)
	u := w.seed(t, 1, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("u")})
	v := w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("v")})

	for _, deleteFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("deleteFirst=%v", deleteFirst), func(t *testing.T) {
			// Both read before either commits.
			del := w.begin(t, 1)
			txRun(t, del, "MATCH (v:Person {name: 'v'}) DETACH DELETE v", nil)
			edge := w.begin(t, 2)
			txRun(t, edge, "MATCH (u:Person {name: 'u'}), (v:Person {name: 'v'}) CREATE (u)-[:KNOWS]->(v)", nil)

			first, second := del, edge
			if !deleteFirst {
				first, second = edge, del
			}
			if err := first.Commit(testCtx(t)); err != nil {
				t.Fatalf("first commit: %v", err)
			}
			if err := second.Commit(testCtx(t)); !errors.Is(err, exec.ErrConflict) {
				t.Fatalf("second commit = %v, want exec.ErrConflict", err)
			}

			// No half-edge: either v and the edge both exist, or neither does.
			alive := len(w.query(t, 1, "MATCH (v:Person {name: 'v'}) RETURN v")) == 1
			out, in := w.adjacency(t, 1, u), w.adjacency(t, 2, v)
			if alive != !deleteFirst {
				t.Fatalf("v alive = %v after %s committed first", alive, map[bool]string{true: "the delete", false: "the edge"}[deleteFirst])
			}
			if alive && (len(out) != 1 || len(in) != 1) {
				t.Errorf("v kept, edge rows: u out %v, v in %v; want one each", out, in)
			}
			if !alive && (len(out) != 0 || len(in) != 0) {
				t.Errorf("v deleted, dangling rows: u out %v, v in %v", out, in)
			}
			if alive {
				// Reset for the next order: v back with no edge.
				fix := w.begin(t, 1)
				txRun(t, fix, "MATCH (:Person {name: 'u'})-[r:KNOWS]->(:Person {name: 'v'}) DELETE r", nil)
				if err := fix.Commit(testCtx(t)); err != nil {
					t.Fatal(err)
				}
			} else {
				v = w.seed(t, 2, 20, w.person, map[uint16]exec.Value{w.name: exec.Str("v")})
			}
		})
	}
}

func TestConcurrentEdgeCreatesOnOneVertexDoNotConflict(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 1, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("a")})
	w.seed(t, 1, 11, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	hub := w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("hub")})

	t1 := w.begin(t, 1)
	txRun(t, t1, "MATCH (a:Person {name: 'a'}), (h:Person {name: 'hub'}) CREATE (a)-[:KNOWS]->(h)", nil)
	t2 := w.begin(t, 2)
	txRun(t, t2, "MATCH (b:Person {name: 'b'}), (h:Person {name: 'hub'}) CREATE (b)-[:KNOWS]->(h)", nil)
	if err := t1.Commit(testCtx(t)); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if err := t2.Commit(testCtx(t)); err != nil {
		t.Fatalf("second commit: %v", err)
	}
	if in := w.adjacency(t, 2, hub); len(in) != 2 {
		t.Errorf("the hub holds %v, want both in-halves", in)
	}
	if got := names(w.query(t, 1, "MATCH (x)-[:KNOWS]->(:Person {name: 'hub'}) RETURN x.name")); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("edges into the hub: %v, want [a b]", got)
	}
}

func TestNodeWriteChurnAndCypherDoNotLoseUpdates(t *testing.T) {
	w := startWriteCluster(t)
	const pid = 2
	vid := w.seed(t, pid, 10, w.counter, map[uint16]exec.Value{w.n: exec.Int(0)})
	key := kv.VertexPropKey(pid, vid, w.n)
	const each = 15
	ctx := testCtx(t)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() { // a Go-API writer on the partition's leader
		defer wg.Done()
		for i := 0; i < each; i++ {
			if err := w.c.Leader(pid).Write(ctx, pid, func(x *kv.Txn) error {
				b, err := x.Get(key)
				if err != nil {
					return err
				}
				v, err := exec.DecodeValue(b)
				if err != nil {
					return err
				}
				n, _ := v.AsInt()
				return x.Set(key, exec.EncodeValue(exec.Int(n+1)))
			}); err != nil {
				errs <- fmt.Errorf("Node.Write: %w", err)
				return
			}
		}
	}()
	go func() { // Cypher from node 1, partition 2 remote, retried on conflict
		defer wg.Done()
		d := w.engine(t, 1)
		for i := 0; i < each; {
			tx, err := d.BeginTx(ctx)
			if err != nil {
				errs <- err
				return
			}
			if _, err := txTry(tx, "MATCH (c:Counter) SET c.n = c.n + 1", nil); err != nil {
				_ = tx.Rollback(ctx)
				errs <- fmt.Errorf("cypher: %w", err)
				return
			}
			err = tx.Commit(ctx)
			switch {
			case err == nil:
				i++
			case errors.Is(err, exec.ErrConflict):
			default:
				errs <- fmt.Errorf("cypher commit: %w", err)
				return
			}
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := w.query(t, 2, "MATCH (c:Counter) RETURN c.n"); len(got) != 1 || got[0][0] != int64(2*each) {
		t.Errorf("counter = %v, want %d", got, 2*each)
	}
}

// MERGE reads and creates across partitions: twice gives one edge.
func TestM5MergeBetweenBoundNodesOnTwoPartitions(t *testing.T) {
	w := startWriteCluster(t)
	a := w.seed(t, 1, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("a")})
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	const merge = "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) MERGE (a)-[r:KNOWS {w: 1}]->(b) ON CREATE SET r.c = 1 ON MATCH SET r.c = r.c + 1"
	for i := 0; i < 2; i++ {
		tx := w.begin(t, 1)
		txRun(t, tx, merge, nil)
		if err := tx.Commit(testCtx(t)); err != nil {
			t.Fatalf("merge %d: %v", i, err)
		}
	}
	if out := w.adjacency(t, 1, a); len(out) != 1 {
		t.Errorf("a holds %v, want one out-edge", out)
	}
	tx := w.begin(t, 1)
	if got := txRun(t, tx, "MATCH (:Person {name: 'a'})-[r:KNOWS]->(:Person {name: 'b'}) RETURN r.c", nil); len(got) != 1 || got[0][0] != int64(2) {
		t.Errorf("r.c = %v, want [[2]]", got)
	}
	// A node MERGE over a remote partition matches what is there and in
	// this transaction's buffer.
	txRun(t, tx, "MERGE (n:Person {name: 'b'}) ON MATCH SET n.n = 1", nil)
	txRun(t, tx, "MERGE (n:Person {name: 'e'}) ON CREATE SET n.n = 2", nil)
	txRun(t, tx, "MERGE (n:Person {name: 'e'}) ON MATCH SET n.n = 3", nil)
	if got := txRun(t, tx, "MATCH (n:Person) WHERE n.n IS NOT NULL RETURN n.name, n.n", nil); len(got) != 2 {
		t.Errorf("merged nodes: %v, want b and e", got)
	}
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := w.query(t, 2, "MATCH (n:Person {name: 'e'}) RETURN n.n"); len(got) != 1 || got[0][0] != int64(3) {
		t.Errorf("e.n = %v, want [[3]]", got)
	}
}

// A transaction's start timestamp holds the store's discard point down for
// as long as the transaction lives, as a query's read timestamp does.
func TestM5ATransactionPinsItsStartAgainstTheDiscard(t *testing.T) {
	w := startWriteCluster(t)
	// No remote-read grace: the discard follows this node's readers
	// exactly, so the pin, and its release, are what move it.
	d, err := server.NewDistributed(w.c.Node(1), w.p.Client(), server.DistributedOptions{RemoteReadGrace: -1})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := d.BeginTx(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	start := tx.StartTS()
	// Until every partition node 1 hosts has closed past start, so only
	// the pin can hold the discard below it.
	n1 := w.c.Node(1)
	Eventually(t, "node 1's partitions closed past the transaction's start", func() bool {
		for _, pid := range n1.Partitions() {
			if l, err := n1.ClosedTS(pid); err != nil || l <= start {
				return false
			}
		}
		return true
	})
	for i := 0; i < 3; i++ {
		res, err := d.Run(testCtx(t), "MATCH (n:Person) RETURN n", nil)
		if err != nil {
			t.Fatal(err)
		}
		for res.Next() {
		}
		res.Close()
	}
	if got := w.c.Node(1).Store().DiscardBelow(); got > start {
		t.Fatalf("discard moved to %d past the live transaction's start %d", got, start)
	}
	txRun(t, tx, "CREATE (:Person {name: 'late'})", nil)
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	res, err := d.Run(testCtx(t), "MATCH (n:Person) RETURN n", nil)
	if err != nil {
		t.Fatal(err)
	}
	for res.Next() {
	}
	res.Close()
	if got := w.c.Node(1).Store().DiscardBelow(); got <= start {
		t.Errorf("discard %d still at or below the finished transaction's start %d", got, start)
	}
}

// A failed statement fails the transaction: its commit is refused and
// nothing it buffered lands. A statement nobody pulled still writes at
// commit.
func TestM5FailedAndUnpulledStatements(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})

	tx := w.begin(t, 1)
	txRun(t, tx, "MATCH (b:Person {name: 'b'}) CREATE (:Person {name: 'x'})-[:KNOWS]->(b)", nil)
	if _, err := txTry(tx, "MATCH (b:Person {name: 'b'}) DELETE b", nil); !errors.Is(err, exec.ErrVertexHasEdges) {
		t.Fatalf("DELETE of a node with relationships = %v, want ErrVertexHasEdges", err)
	}
	if _, err := txTry(tx, "CREATE (:Person {name: 'y'})", nil); err == nil {
		t.Error("a failed transaction ran another statement")
	}
	if err := tx.Commit(testCtx(t)); err == nil {
		t.Fatal("a failed transaction committed")
	}
	if got := names(w.query(t, 1, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"b"}) {
		t.Errorf("after the refused commit: %v, want [b]", got)
	}

	tx = w.begin(t, 1)
	res, err := tx.Run(testCtx(t), "MATCH (b:Person {name: 'b'}) SET b.n = 9 CREATE (:Person {name: 'z'})", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = res // never pulled
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatalf("commit of an unpulled statement: %v", err)
	}
	if got := w.query(t, 2, "MATCH (n:Person {name: 'b'}) RETURN n.n"); len(got) != 1 || got[0][0] != int64(9) {
		t.Errorf("b.n = %v, want [[9]]", got)
	}
	if got := names(w.query(t, 1, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"b", "z"}) {
		t.Errorf("after the unpulled commit: %v, want [b z]", got)
	}
}

// The external-id dictionary is kept per partition, each entry with its
// vertex: a seek, a MERGE and a duplicate check each read every partition's.
func TestM5ExternalIDsAcrossPartitions(t *testing.T) {
	w := startWriteCluster(t)
	var id uint16
	for _, nd := range w.c.Nodes() {
		cat, err := catalog.Open(nd.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if id, err = cat.EnsureProp(catalog.ExternalIDProp); err != nil {
			t.Fatal(err)
		}
	}
	b := w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b"), id: exec.Int(5)})
	if err := w.c.Leader(2).Write(testCtx(t), 2, func(x *kv.Txn) error {
		return x.PutExtID(2, w.person, 5, b)
	}); err != nil {
		t.Fatal(err)
	}

	tx := w.begin(t, 1)
	if got := names(txRun(t, tx, "MATCH (n:Person {id: 5}) RETURN n.name", nil)); !slices.Equal(got, []string{"b"}) {
		t.Errorf("seek on a remote partition: %v, want [b]", got)
	}
	txRun(t, tx, "MERGE (n:Person {id: 5}) ON MATCH SET n.n = 1", nil)
	if _, err := txTry(tx, "CREATE (:Person {id: 5})", nil); !errors.Is(err, server.ErrDuplicateExternalID) {
		t.Fatalf("a duplicate of a remote partition's id = %v, want ErrDuplicateExternalID", err)
	}
	_ = tx.Rollback(testCtx(t))

	tx = w.begin(t, 1)
	txRun(t, tx, "MATCH (n:Person {name: 'b'}) SET n.id = 6", nil)
	if got := names(txRun(t, tx, "MATCH (n:Person {id: 6}) RETURN n.name", nil)); !slices.Equal(got, []string{"b"}) {
		t.Errorf("seek after moving the id in this transaction: %v, want [b]", got)
	}
	if got := txRun(t, tx, "MATCH (n:Person {id: 5}) RETURN n.name", nil); len(got) != 0 {
		t.Errorf("the old id still resolves: %v", got)
	}
	txRun(t, tx, "CREATE (:Person {id: 5, name: 'c'})", nil)
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}

	// Two transactions giving one new id to two vertices, on partitions
	// of their own, do not both commit. Here they commit one after the
	// other; TestM5CrossingExternalIDsDoNotBothCommit interleaves their
	// prewrites.
	t1 := w.begin(t, 1)
	txRun(t, t1, "MATCH (n:Person {name: 'b'}) SET n.id = 8", nil)
	t2 := w.begin(t, 1)
	txRun(t, t2, "CREATE (:Person {id: 8})", nil)
	if err := t1.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(testCtx(t)); !errors.Is(err, exec.ErrConflict) {
		t.Errorf("second holder of id 8 = %v, want exec.ErrConflict", err)
	}
}

// A statement reads what was there before it wrote (Eager), and the next
// clause and statement read what it wrote.
func TestM5AStatementDoesNotSeeItsOwnWritesMidRead(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 1, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("a")})
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	tx := w.begin(t, 1)
	txRun(t, tx, "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) CREATE (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(a)", nil)
	txRun(t, tx, "MATCH (n:Person) CREATE (:Person {name: 'copy'})", nil)
	txRun(t, tx, "MATCH (x:Person)-[:KNOWS]->(y) CREATE (x)-[:KNOWS]->(y)", nil)
	if got := txRun(t, tx, "MATCH (n:Person) RETURN count(n)", nil); got[0][0] != int64(4) {
		t.Errorf("persons = %v, want 4", got)
	}
	if got := txRun(t, tx, "MATCH (:Person)-[r:KNOWS]->() RETURN count(r)", nil); got[0][0] != int64(4) {
		t.Errorf("edges = %v, want 4", got)
	}
	if got := txRun(t, tx, "CREATE (:Person {name: 'later'}) WITH 1 AS x MATCH (n:Person) RETURN count(n)", nil); got[0][0] != int64(5) {
		t.Errorf("a read after a write in one statement = %v, want 5", got)
	}
}

// A name a cluster transaction registers reaches the catalog of every
// partition it writes, with its commit: what a reader of that partition's
// own catalog (the delta stream, features, a split's carried names) uses.
func TestM5NamesFirstUsedInATransactionLandWithItsCommit(t *testing.T) {
	w := startWriteCluster(t)
	b := w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	tx := w.begin(t, 1)
	// The edge type is new; its in-half lands on partition 2, which node
	// 1 does not host and no Node.Write of this transaction touches.
	txRun(t, tx, "MATCH (b:Person {name: 'b'}) CREATE (:Fresh)-[:FRESHLY {since: 1}]->(b)", nil)
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	named := func(pid uint32, name string) bool {
		entries, err := catalog.Entries(w.c.Node(2).Store(), pid)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Name == name {
				return true
			}
		}
		return false
	}
	Eventually(t, "partition 2's own catalog to name FRESHLY", func() bool { return named(2, "FRESHLY") })
	// The property lives in the out-half, on partition 1, and is named
	// there; partition 2 holds no row that uses it.
	Eventually(t, "partition 1's own catalog to name since", func() bool { return named(1, "since") })
	// A split carries the parent's own catalog to the child.
	w.c.SplitPartition(t, 2, 3, b+1)
	Eventually(t, "the split child to name FRESHLY", func() bool { return named(3, "FRESHLY") })
}

// A node that has learned more names than one commit can carry still
// commits a small transaction to a remote partition: the commit carries the
// names its rows use, not everything the node knows.
func TestM5ACommitCarriesOnlyTheNamesItUses(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	cat, err := catalog.Open(w.c.Node(1).Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	// Over txn.MaxDirectTxnBytes together, learned on node 1 alone.
	pad := strings.Repeat("x", 4000)
	for i := 0; i < 1100; i++ {
		if _, err := cat.EnsureProp(fmt.Sprintf("junk%04d-%s", i, pad)); err != nil {
			t.Fatal(err)
		}
	}
	tx := w.begin(t, 1)
	txRun(t, tx, "MATCH (b:Person {name: 'b'}) CREATE (:Person {name: 'x'})-[:USES {w: 1}]->(b)", nil)
	if err := tx.Commit(testCtx(t)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	entries, err := catalog.Entries(w.c.Node(2).Store(), 2)
	if err != nil {
		t.Fatal(err)
	}
	var uses bool
	for _, e := range entries {
		if strings.HasPrefix(e.Name, "junk") {
			t.Fatalf("partition 2 was carried %q, which none of its rows uses", e.Name[:8])
		}
		uses = uses || e.Name == "USES"
	}
	if !uses {
		t.Error("partition 2's catalog lacks USES, which its in-half uses")
	}
}

//go:build boltgate

// Package bolttest is the M5-1 gate: the official Neo4j Go driver against
// a three-node managed cluster, each node serving Bolt.
//
// Run with: go test -count=1 -tags boltgate ./test/bolt/ -v
//
// The cluster is in-process (test/cluster's harness), so a test can also
// write through cluster.Node.Write directly; the kill-mid-commit tests run
// real processes instead (see kill_test.go), because a SIGKILL is the point.
package bolttest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j/config"

	"triegraph/internal/bolt"
	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/server"
	clustertest "triegraph/test/cluster"
)

// gate is a three-node managed cluster with a Bolt listener and a driver
// per node.
//
// Placement: partition 1 on node 1 alone, partition 2 on all three. A
// node's CREATEs take ids from its lowest hosted partition, so node 1
// creates in partition 1 and nodes 2 and 3 create in partition 2 — which
// is what puts the two ends of a relationship in different partitions
// using nothing but Cypher.
type gate struct {
	c       *clustertest.Cluster
	p       *clustertest.PDCluster
	drivers map[uint64]neo4j.DriverWithContext
}

func startGate(t *testing.T) *gate {
	t.Helper()
	const parts = 2
	placement := map[uint32][]uint64{1: {1}, 2: {1, 2, 3}}
	p := clustertest.StartPD(t, 3)
	req := &rpc.BootstrapRequest{}
	for id := uint64(1); id <= 3; id++ {
		req.Stores = append(req.Stores, &rpc.StorePb{Id: id, Addr: fmt.Sprintf("node-%d", id)})
	}
	for i := 0; i < parts; i++ {
		pid := uint32(i + 1)
		r := clustertest.ShardBounds(i, parts)
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id: pid, Voters: placement[pid], RangeLo: r.Lo, RangeHi: r.Hi,
		})
	}
	bctx, bcancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer bcancel()
	if _, err := p.Client().Bootstrap(bctx, req); err != nil {
		t.Fatal(err)
	}
	c := clustertest.Start(t, 3, parts, clustertest.WithManagedStore(),
		clustertest.WithPD(p), clustertest.WithPlacement(placement))

	g := &gate{c: c, p: p, drivers: map[uint64]neo4j.DriverWithContext{}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for id := uint64(1); id <= 3; id++ {
		d, err := server.NewDistributed(c.Node(id), p.Client(), server.DistributedOptions{})
		if err != nil {
			t.Fatal(err)
		}
		srv := bolt.NewServer("127.0.0.1:0", d)
		if err := srv.Listen(); err != nil {
			t.Fatal(err)
		}
		go func() { _ = srv.Serve(ctx) }()
		drv := newDriver(t, srv.Addr())
		g.drivers[id] = drv
	}
	return g
}

// newDriver opens a direct (bolt://) driver on addr: no routing table, the
// session talks to exactly this node.
func newDriver(t *testing.T, addr net.Addr) neo4j.DriverWithContext {
	t.Helper()
	drv, err := neo4j.NewDriverWithContext("bolt://"+addr.String(), neo4j.NoAuth(),
		func(c *config.Config) {
			c.MaxTransactionRetryTime = 5 * time.Minute
			c.SocketConnectTimeout = 5 * time.Second
		})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = drv.Close(context.Background()) })
	return drv
}

func gateCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// session opens a session on node id's driver, closed with the test.
func (g *gate) session(t *testing.T, id uint64) neo4j.SessionWithContext {
	t.Helper()
	s := g.drivers[id].NewSession(context.Background(), neo4j.SessionConfig{})
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// read runs q in a read transaction (ExecuteRead) on node id and returns
// every row.
func (g *gate) read(t *testing.T, id uint64, q string, params map[string]any) [][]any {
	t.Helper()
	rows, err := g.session(t, id).ExecuteRead(gateCtx(t), func(tx neo4j.ManagedTransaction) (any, error) {
		return collect(gateCtx(t), tx, q, params)
	})
	if err != nil {
		t.Fatalf("read on node %d: %s: %v", id, q, err)
	}
	return rows.([][]any)
}

// write runs q in a write transaction (ExecuteWrite) on node id.
func (g *gate) write(t *testing.T, id uint64, q string, params map[string]any) [][]any {
	t.Helper()
	rows, err := g.session(t, id).ExecuteWrite(gateCtx(t), func(tx neo4j.ManagedTransaction) (any, error) {
		return collect(gateCtx(t), tx, q, params)
	})
	if err != nil {
		t.Fatalf("write on node %d: %s: %v", id, q, err)
	}
	return rows.([][]any)
}

type runner interface {
	Run(ctx context.Context, cypher string, params map[string]any) (neo4j.ResultWithContext, error)
}

func collect(ctx context.Context, tx runner, q string, params map[string]any) ([][]any, error) {
	res, err := tx.Run(ctx, q, params)
	if err != nil {
		return nil, err
	}
	var rows [][]any
	for res.Next(ctx) {
		rows = append(rows, res.Record().Values)
	}
	return rows, res.Err()
}

// The driver negotiates Bolt, says HELLO, and runs a RUN/PULL inside a
// read transaction function, on every node.
func TestTheDriverConnectsAndReads(t *testing.T) {
	g := startGate(t)
	for id := uint64(1); id <= 3; id++ {
		if err := g.drivers[id].VerifyConnectivity(gateCtx(t)); err != nil {
			t.Fatalf("node %d: VerifyConnectivity: %v", id, err)
		}
		rows := g.read(t, id, "RETURN 1 + $x AS n", map[string]any{"x": int64(41)})
		if len(rows) != 1 || rows[0][0] != int64(42) {
			t.Fatalf("node %d: RETURN 1 + 41 = %v, want [[42]]", id, rows)
		}
	}
}

// one runs q on a fresh read transaction and returns the single value it
// returns, failing unless exactly one row with one column came back.
func (g *gate) one(t *testing.T, id uint64, q string, params map[string]any) any {
	t.Helper()
	rows := g.read(t, id, q, params)
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("node %d: %s returned %v, want one value", id, q, rows)
	}
	return rows[0][0]
}

// SPEC 1: every goal clause round-trips — written in one transaction, read
// back through a new one on a different node — including a relationship
// whose ends are in different partitions.
func TestEveryWriteClauseRoundTrips(t *testing.T) {
	g := startGate(t)

	// CREATE of nodes: node 1 creates in partition 1, node 2 in partition 2.
	g.write(t, 1, "CREATE (a:Person {name: 'a', age: 30})", nil)
	g.write(t, 2, "CREATE (b:Person {name: 'b', age: 40})", nil)
	if got := g.one(t, 3, "MATCH (p:Person) RETURN count(p)", nil); got != int64(2) {
		t.Fatalf("persons = %v, want 2", got)
	}

	// CREATE of a relationship across partitions, from the third node.
	g.write(t, 3, "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) "+
		"CREATE (a)-[:KNOWS {since: 2020}]->(b)", nil)
	rows := g.read(t, 1, "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.name, r.since, b.name", nil)
	if len(rows) != 1 || rows[0][0] != "a" || rows[0][1] != int64(2020) || rows[0][2] != "b" {
		t.Fatalf("a-[KNOWS]->b read from node 1 = %v", rows)
	}
	// Both halves: from the destination's side too.
	rows = g.read(t, 2, "MATCH (b:Person {name: 'b'})<-[:KNOWS]-(x) RETURN x.name", nil)
	if len(rows) != 1 || rows[0][0] != "a" {
		t.Fatalf("b's in-edges read from node 2 = %v", rows)
	}

	// SET: a property, n += map, n = map, a label.
	g.write(t, 2, "MATCH (a:Person {name: 'a'}) SET a.age = 31", nil)
	g.write(t, 3, "MATCH (a:Person {name: 'a'}) SET a += {city: 'Oslo', age: 32}", nil)
	g.write(t, 1, "MATCH (b:Person {name: 'b'}) SET b = {name: 'b', z: 1}", nil)
	g.write(t, 2, "MATCH (a:Person {name: 'a'}) SET a:Admin", nil)
	rows = g.read(t, 3, "MATCH (a:Admin) RETURN a.name, a.age, a.city", nil)
	if len(rows) != 1 || rows[0][0] != "a" || rows[0][1] != int64(32) || rows[0][2] != "Oslo" {
		t.Fatalf("after SET, a = %v, want [a 32 Oslo] with label Admin", rows)
	}
	rows = g.read(t, 3, "MATCH (b:Person {name: 'b'}) RETURN b.age, b.z", nil)
	if len(rows) != 1 || rows[0][0] != nil || rows[0][1] != int64(1) {
		t.Fatalf("after SET b = map, b = %v, want [<nil> 1]", rows)
	}

	// REMOVE: a property and a label.
	g.write(t, 1, "MATCH (a:Person {name: 'a'}) REMOVE a.city, a:Admin", nil)
	if got := g.one(t, 2, "MATCH (a:Admin) RETURN count(a)", nil); got != int64(0) {
		t.Fatalf("Admins after REMOVE = %v, want 0", got)
	}
	if got := g.one(t, 2, "MATCH (a:Person {name: 'a'}) RETURN a.city", nil); got != nil {
		t.Fatalf("a.city after REMOVE = %v, want null", got)
	}

	// MERGE of a node: the first creates, the second matches.
	const mergeNode = "MERGE (c:Person {name: 'c'}) ON CREATE SET c.made = 1 ON MATCH SET c.seen = 1"
	g.write(t, 3, mergeNode, nil)
	g.write(t, 1, mergeNode, nil)
	rows = g.read(t, 2, "MATCH (c:Person {name: 'c'}) RETURN c.made, c.seen", nil)
	if len(rows) != 1 || rows[0][0] != int64(1) || rows[0][1] != int64(1) {
		t.Fatalf("after MERGE twice, c = %v, want one node [1 1]", rows)
	}

	// MERGE of a relationship pattern, across partitions (a in 1, c in 2).
	const mergeRel = "MATCH (a:Person {name: 'a'}), (c:Person {name: 'c'}) " +
		"MERGE (a)-[r:LIKES]->(c) ON CREATE SET r.n = 1 ON MATCH SET r.n = r.n + 1"
	g.write(t, 2, mergeRel, nil)
	g.write(t, 3, mergeRel, nil)
	rows = g.read(t, 1, "MATCH (:Person {name: 'a'})-[r:LIKES]->(:Person {name: 'c'}) RETURN r.n", nil)
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("after MERGE of a relationship twice = %v, want one edge with n = 2", rows)
	}

	// DELETE of a node that still has relationships fails, as in Neo4j.
	_, err := g.session(t, 1).ExecuteWrite(gateCtx(t), func(tx neo4j.ManagedTransaction) (any, error) {
		return collect(gateCtx(t), tx, "MATCH (b:Person {name: 'b'}) DELETE b", nil)
	})
	var nerr *neo4j.Neo4jError
	if !errors.As(err, &nerr) {
		t.Fatalf("DELETE of a connected node = %v, want a Neo4j error", err)
	}
	if nerr.Code != "Neo.ClientError.Schema.ConstraintValidationFailed" {
		t.Errorf("DELETE of a connected node failed as %s, want Neo4j's "+
			"Neo.ClientError.Schema.ConstraintValidationFailed", nerr.Code)
	}
	if got := g.one(t, 2, "MATCH (b:Person {name: 'b'}) RETURN count(b)", nil); got != int64(1) {
		t.Fatalf("b after a refused DELETE: count %v, want 1", got)
	}

	// DELETE of a relationship, then of the now-unconnected node.
	g.write(t, 3, "MATCH (:Person {name: 'a'})-[r:LIKES]->() DELETE r", nil)
	g.write(t, 1, "MATCH (c:Person {name: 'c'}) DELETE c", nil)
	if got := g.one(t, 2, "MATCH (c:Person {name: 'c'}) RETURN count(c)", nil); got != int64(0) {
		t.Fatalf("c after DELETE: count %v, want 0", got)
	}
	if got := g.one(t, 2, "MATCH (:Person {name: 'a'})-[r:LIKES]->() RETURN count(r)", nil); got != int64(0) {
		t.Fatalf("LIKES after DELETE: %v, want 0", got)
	}

	// DETACH DELETE takes the node and both halves of its relationship.
	g.write(t, 2, "MATCH (b:Person {name: 'b'}) DETACH DELETE b", nil)
	if got := g.one(t, 3, "MATCH (p:Person) RETURN count(p)", nil); got != int64(1) {
		t.Fatalf("persons after DETACH DELETE = %v, want 1", got)
	}
	if got := g.one(t, 1, "MATCH (:Person {name: 'a'})-[r]->() RETURN count(r)", nil); got != int64(0) {
		t.Fatalf("a's out-edges after DETACH DELETE of b = %v, want 0", got)
	}
}

// SPEC 2 (rollback): a transaction that creates vertices and edges across
// partitions and then rolls back leaves nothing — though it saw its own
// writes while it ran.
func TestARolledBackTransactionLeavesNothing(t *testing.T) {
	g := startGate(t)
	g.write(t, 1, "CREATE (:Hub {name: 'hub'})", nil) // partition 1

	ctx := gateCtx(t)
	tx, err := g.session(t, 3).BeginTransaction(ctx) // node 3 creates in partition 2
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := collect(ctx, tx, "MATCH (h:Hub {name: 'hub'}) "+
			"CREATE (s:Spoke {i: $i})-[:TO]->(h)", map[string]any{"i": int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := collect(ctx, tx, "MATCH (s:Spoke)-[:TO]->(:Hub) RETURN count(s)", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0][0] != int64(3) {
		t.Fatalf("inside the transaction, spokes = %v, want 3", rows)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	for id := uint64(1); id <= 3; id++ {
		if got := g.one(t, id, "MATCH (s:Spoke) RETURN count(s)", nil); got != int64(0) {
			t.Errorf("node %d: spokes after ROLLBACK = %v, want 0", id, got)
		}
		if got := g.one(t, id, "MATCH (h:Hub)<-[r]-() RETURN count(r)", nil); got != int64(0) {
			t.Errorf("node %d: hub in-edges after ROLLBACK = %v, want 0", id, got)
		}
	}
}

// SPEC 3: two reads in one transaction agree while another session commits
// between them — a point read and a scan alike.
func TestTwoReadsInATransactionAgree(t *testing.T) {
	g := startGate(t)
	g.write(t, 1, "CREATE (:Box {k: 'x', v: 1})", nil)
	g.write(t, 2, "CREATE (:Box {k: 'y', v: 1})", nil)

	ctx := gateCtx(t)
	tx, err := g.session(t, 3).BeginTransaction(ctx,
		neo4j.WithTxMetadata(map[string]any{"gate": "isolation"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Close(ctx) }()
	const q = "MATCH (b:Box) RETURN count(b), sum(b.v)"
	const point = "MATCH (b:Box {k: 'x'}) RETURN b.v"
	first, err := collect(ctx, tx, q, nil)
	if err != nil {
		t.Fatal(err)
	}
	firstPoint, err := collect(ctx, tx, point, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Another session commits between the two reads: a change to each box
	// and a new one.
	g.write(t, 1, "MATCH (b:Box) SET b.v = b.v + 10", nil)
	g.write(t, 2, "CREATE (:Box {k: 'z', v: 100})", nil)

	second, err := collect(ctx, tx, q, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(first) != fmt.Sprint(second) || fmt.Sprint(first) != "[[2 2]]" {
		t.Fatalf("two reads in one transaction: %v then %v, want [[2 2]] both times", first, second)
	}
	secondPoint, err := collect(ctx, tx, point, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(firstPoint) != fmt.Sprint(secondPoint) || fmt.Sprint(firstPoint) != "[[1]]" {
		t.Fatalf("two point reads in one transaction: %v then %v, want [[1]] both times", firstPoint, secondPoint)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := g.read(t, 3, q, nil); fmt.Sprint(got) != "[[3 122]]" {
		t.Fatalf("after the transaction, a new one reads %v, want [[3 122]]", got)
	}
}

// SPEC 3: a transaction reads its own writes — creates, updates and
// deletes — before it commits, and nobody else does.
func TestReadYourWritesThroughTheDriver(t *testing.T) {
	g := startGate(t)
	g.write(t, 1, "CREATE (:Item {k: 'old', v: 1})", nil)

	ctx := gateCtx(t)
	tx, err := g.session(t, 2).BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Close(ctx) }()
	steps := []struct{ write, read, want string }{
		{"CREATE (:Item {k: 'new', v: 2})", "MATCH (i:Item) RETURN i.k ORDER BY i.k", "[[new] [old]]"},
		{"MATCH (i:Item {k: 'old'}) SET i.v = 5", "MATCH (i:Item {k: 'old'}) RETURN i.v", "[[5]]"},
		{"MATCH (i:Item {k: 'old'}) DELETE i", "MATCH (i:Item) RETURN i.k, i.v", "[[new 2]]"},
	}
	for _, s := range steps {
		if _, err := collect(ctx, tx, s.write, nil); err != nil {
			t.Fatalf("%s: %v", s.write, err)
		}
		got, err := collect(ctx, tx, s.read, nil)
		if err != nil {
			t.Fatalf("%s: %v", s.read, err)
		}
		if fmt.Sprint(got) != s.want {
			t.Fatalf("after %q the transaction reads %v, want %s", s.write, got, s.want)
		}
	}
	// Uncommitted: invisible elsewhere.
	if got := g.read(t, 3, "MATCH (i:Item) RETURN i.k, i.v", nil); fmt.Sprint(got) != "[[old 1]]" {
		t.Fatalf("before COMMIT another session reads %v, want [[old 1]]", got)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := g.read(t, 3, "MATCH (i:Item) RETURN i.k, i.v", nil); fmt.Sprint(got) != "[[new 2]]" {
		t.Fatalf("after COMMIT another session reads %v, want [[new 2]]", got)
	}
}

// SPEC 4: concurrent ExecuteWrite increments of one property from eight
// sessions on three nodes end at exactly sessions × each. Every conflict
// surfaces as a transient error the driver retries on its own.
func TestConcurrentIncrementsAreExact(t *testing.T) {
	g := startGate(t)
	g.write(t, 1, "CREATE (:Counter {n: 0})", nil) // partition 1: remote from nodes 2 and 3
	const sessions, each = 8, 50

	var wg sync.WaitGroup
	errs := make(chan error, sessions)
	for s := 0; s < sessions; s++ {
		wg.Add(1)
		go func(node uint64) {
			defer wg.Done()
			sess := g.drivers[node].NewSession(context.Background(), neo4j.SessionConfig{})
			defer func() { _ = sess.Close(context.Background()) }()
			for i := 0; i < each; i++ {
				_, err := sess.ExecuteWrite(context.Background(), func(tx neo4j.ManagedTransaction) (any, error) {
					return collect(context.Background(), tx, "MATCH (c:Counter) SET c.n = c.n + 1", nil)
				})
				if err != nil {
					errs <- fmt.Errorf("node %d increment %d: %w", node, i, err)
					return
				}
			}
		}(uint64(s%3 + 1))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for id := uint64(1); id <= 3; id++ {
		if got := g.one(t, id, "MATCH (c:Counter) RETURN c.n", nil); got != int64(sessions*each) {
			t.Errorf("node %d reads the counter at %v, want %d", id, got, sessions*each)
		}
	}
}

// SPEC 6: Go-API writers (Node.Write, read-modify-write on the partition's
// leader) churn the same key concurrently with Cypher transactions through
// the driver. Neither loses the other's update.
func TestNodeWriteChurnLosesNothing(t *testing.T) {
	g := startGate(t)
	const pid = 2
	leader := g.c.Leader(pid)
	if leader == nil {
		g.c.WaitForLeader(t, pid)
		leader = g.c.Leader(pid)
	}
	// The names, then the counter, written straight into partition 2.
	cat, err := catalog.Open(leader.Store(), pid)
	if err != nil {
		t.Fatal(err)
	}
	label, err := cat.EnsureLabel("Churn")
	if err != nil {
		t.Fatal(err)
	}
	prop, err := cat.EnsureProp("n")
	if err != nil {
		t.Fatal(err)
	}
	vid := clustertest.ShardBounds(pid-1, 2).Lo + 10
	key := kv.VertexPropKey(pid, vid, prop)
	if err := leader.Write(gateCtx(t), pid, func(x *kv.Txn) error {
		if err := x.CreateVertex(pid, vid, []uint16{label}); err != nil {
			return err
		}
		return x.Set(key, exec.EncodeValue(exec.Int(0)))
	}); err != nil {
		t.Fatal(err)
	}

	const direct, sessions, each = 100, 4, 25
	var wg sync.WaitGroup
	errs := make(chan error, sessions+1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		for i := 0; i < direct; i++ {
			if err := leader.Write(ctx, pid, func(x *kv.Txn) error {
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
				errs <- fmt.Errorf("Node.Write %d: %w", i, err)
				return
			}
		}
	}()
	for s := 0; s < sessions; s++ {
		wg.Add(1)
		go func(node uint64) {
			defer wg.Done()
			sess := g.drivers[node].NewSession(context.Background(), neo4j.SessionConfig{})
			defer func() { _ = sess.Close(context.Background()) }()
			for i := 0; i < each; i++ {
				if _, err := sess.ExecuteWrite(context.Background(), func(tx neo4j.ManagedTransaction) (any, error) {
					return collect(context.Background(), tx, "MATCH (c:Churn) SET c.n = c.n + 1", nil)
				}); err != nil {
					errs <- fmt.Errorf("node %d increment %d: %w", node, i, err)
					return
				}
			}
		}(uint64(s%3 + 1))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	want := int64(direct + sessions*each)
	for id := uint64(1); id <= 3; id++ {
		if got := g.one(t, id, "MATCH (c:Churn) RETURN c.n", nil); got != want {
			t.Errorf("node %d reads the counter at %v, want %d", id, got, want)
		}
	}
}

package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// eachMode runs a test against every single node that takes Cypher
// writes: a managed one. An unmanaged node refuses them by name (see
// TestCypherWritesOnAnUnmanagedSingleNodeAreRefusedByName), so its commit
// path -- Badger's oracle -- is no longer one a Cypher write reaches.
func eachMode(t *testing.T, fn func(t *testing.T, n *Node)) {
	for _, m := range []struct {
		name    string
		managed bool
	}{{"managed", true}} {
		t.Run(m.name, func(t *testing.T) {
			n, err := Open(Options{InMemory: true, PID: 1, Managed: m.managed})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = n.Close() })
			fn(t, n)
		})
	}
}

func begin(t *testing.T, n *Node) *LocalTx {
	t.Helper()
	tx, err := n.BeginTx(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

// txQuery runs one statement in tx and drains it.
func txQuery(t *testing.T, tx *LocalTx, q string) [][]any {
	t.Helper()
	res, err := tx.Run(context.Background(), q, nil)
	return drain(t, res, err)
}

func commit(t *testing.T, tx *LocalTx) {
	t.Helper()
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func counter(t *testing.T, n *Node, key []byte) uint64 {
	t.Helper()
	var c uint64
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		c = binary.BigEndian.Uint64(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCreateNodesAndRelationshipsRoundTrip(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (a:Person {name:'A'})-[:KNOWS {since:1}]->(b:Person {name:'B'})")
		commit(t, tx)

		tx = begin(t, n)
		defer func() { _ = tx.Rollback(context.Background()) }()
		rows := txQuery(t, tx, "MATCH (a)-[r:KNOWS]->(b) RETURN a.name, r.since, b.name")
		if len(rows) != 1 || rows[0][0] != "A" || rows[0][1] != int64(1) || rows[0][2] != "B" {
			t.Fatalf("rows = %v, want [[A 1 B]]", rows)
		}
	})
}

func TestAnUncommittedCreateIsInvisibleToOthersAndVisibleToItself(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:Person {name:'X'})-[:KNOWS]->(:Person {name:'Y'})")

		// Its own later statements see it, through every read path: a label
		// scan, a property read, an expansion.
		rows := txQuery(t, tx, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name")
		if len(rows) != 1 || rows[0][0] != "X" || rows[0][1] != "Y" {
			t.Fatalf("own read: rows = %v, want [[X Y]]", rows)
		}

		// Nobody else does: not a plain read, not another transaction.
		if rows := query(t, n, "MATCH (p:Person) RETURN p.name"); len(rows) != 0 {
			t.Fatalf("outside read: rows = %v, want none", rows)
		}
		other := begin(t, n)
		if rows := txQuery(t, other, "MATCH (p:Person) RETURN p.name"); len(rows) != 0 {
			t.Fatalf("other transaction: rows = %v, want none", rows)
		}

		commit(t, tx)
		// other's snapshot predates the commit, and stays that way.
		if rows := txQuery(t, other, "MATCH (p:Person) RETURN p.name"); len(rows) != 0 {
			t.Fatalf("other transaction after the commit: rows = %v, want none", rows)
		}
		_ = other.Rollback(context.Background())
		if rows := query(t, n, "MATCH (p:Person) RETURN p.name"); len(rows) != 2 {
			t.Fatalf("after commit: rows = %v, want 2", rows)
		}
	})
}

func TestARolledBackCreateLeavesNothing(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:Person {name:'A'})")
		commit(t, tx)
		person, _ := n.Catalog().LabelID("Person")
		cardBefore := counter(t, n, kv.LabelCardinalityKey(n.PID(), person))
		if cardBefore != 1 {
			t.Fatalf("cardinality after one create = %d, want 1", cardBefore)
		}

		tx = begin(t, n)
		txQuery(t, tx, "CREATE (:Person {name:'B'})-[:KNOWS]->(:Person {name:'C'})")
		if err := tx.Rollback(context.Background()); err != nil {
			t.Fatal(err)
		}

		if rows := query(t, n, "MATCH (p:Person) RETURN p.name"); len(rows) != 1 || rows[0][0] != "A" {
			t.Fatalf("rows = %v, want only A", rows)
		}
		if got := counter(t, n, kv.LabelCardinalityKey(n.PID(), person)); got != cardBefore {
			t.Fatalf("label cardinality = %d after a rollback, want %d", got, cardBefore)
		}
		knows, _ := n.Catalog().EdgeTypeID("KNOWS")
		if got := counter(t, n, kv.EdgeTypeCountKey(n.PID(), knows)); got != 0 {
			t.Fatalf("edge-type count = %d after a rollback, want 0", got)
		}
		if c, err := n.VertexCount(); err != nil || c != 1 {
			t.Fatalf("vertex stubs = %d (%v), want 1", c, err)
		}
	})
}

func TestAStatementDoesNotSeeItsOwnWritesMidScan(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:Person), (:Person), (:Person)")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:Person) CREATE (:Person)")
		commit(t, tx)
		rows := query(t, n, "MATCH (p:Person) RETURN count(p)")
		if len(rows) != 1 || rows[0][0] != int64(6) {
			t.Fatalf("count = %v, want 6", rows)
		}
		person, _ := n.Catalog().LabelID("Person")
		if got := counter(t, n, kv.LabelCardinalityKey(n.PID(), person)); got != 6 {
			t.Fatalf("label cardinality = %d, want 6", got)
		}
	})
}

func TestAnUnknownLabelInCreateIsRegistered(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		if _, ok := n.Catalog().LabelID("Brand"); ok {
			t.Fatal("Brand registered before the test")
		}
		tx := begin(t, n)
		rows := txQuery(t, tx, "CREATE (b:Brand {name:'new'}) RETURN b.name")
		if len(rows) != 1 || rows[0][0] != "new" {
			t.Fatalf("CREATE ... RETURN rows = %v, want [[new]]", rows)
		}
		commit(t, tx)
		if _, ok := n.Catalog().LabelID("Brand"); !ok {
			t.Fatal("CREATE did not register its label")
		}
		if rows := query(t, n, "MATCH (b:Brand) RETURN b.name"); len(rows) != 1 || rows[0][0] != "new" {
			t.Fatalf("rows = %v, want [[new]]", rows)
		}
	})
}

// First committer wins: two transactions that began before either
// committed and wrote the same key cannot both commit, however the two
// commits interleave.
func TestConcurrentTransactionsWritingOneKeyConflict(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:Person {name:'A'})")
		commit(t, tx)
		vid := onlyVertex(t, n)
		name, err := n.Catalog().EnsureProp("name")
		if err != nil {
			t.Fatal(err)
		}

		for round := 0; round < 20; round++ {
			t1, t2 := begin(t, n), begin(t, n)
			if err := t1.SetProp(vid, name, exec.Str("t1")); err != nil {
				t.Fatal(err)
			}
			if err := t2.SetProp(vid, name, exec.Str("t2")); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i, x := range []*LocalTx{t1, t2} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs[i] = x.Commit(context.Background())
				}()
			}
			wg.Wait()
			ok, conflicts := 0, 0
			for _, err := range errs {
				switch {
				case err == nil:
					ok++
				case errors.Is(err, exec.ErrConflict):
					conflicts++
				default:
					t.Fatalf("round %d: unexpected error %v", round, err)
				}
			}
			if ok != 1 || conflicts != 1 {
				t.Fatalf("round %d: %d committed, %d conflicted; want exactly one of each", round, ok, conflicts)
			}
		}
	})
}

// Counters are deltas, never conflict-checked: concurrent creates of one
// label all commit, and the cardinality counts every one of them.
func TestConcurrentCreatesDoNotConflictAndCountExactly(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		const k = 8
		txs := make([]*LocalTx, k)
		for i := range txs {
			txs[i] = begin(t, n)
			txQuery(t, txs[i], "CREATE (:Person)")
		}
		var wg sync.WaitGroup
		errs := make([]error, k)
		for i, x := range txs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = x.Commit(context.Background())
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("tx %d: %v", i, err)
			}
		}
		person, _ := n.Catalog().LabelID("Person")
		if got := counter(t, n, kv.LabelCardinalityKey(n.PID(), person)); got != k {
			t.Fatalf("label cardinality = %d, want %d", got, k)
		}
	})
}

func onlyVertex(t *testing.T, n *Node) uint64 {
	t.Helper()
	var vids []uint64
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(n.PID(), kv.TagVertexStub), func(k, _ []byte) error {
			if v, ok := kv.OwnerVID(k); ok {
				vids = append(vids, v)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if len(vids) != 1 {
		t.Fatalf("vertices = %v, want one", vids)
	}
	return vids[0]
}

// The same through an expansion, whose cursors open per row and so would
// see the statement's earlier writes without the Eager: A->B grows one
// edge, from B, not a chain.
func TestAStatementDoesNotSeeItsOwnWritesMidExpansion(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:Person {name:'A'})-[:KNOWS]->(:Person {name:'B'})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (a:Person)-[:KNOWS]->(b:Person) CREATE (b)-[:KNOWS]->(:Person)")
		commit(t, tx)
		rows := query(t, n, "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN count(r)")
		if len(rows) != 1 || rows[0][0] != int64(2) {
			t.Fatalf("edges = %v, want 2", rows)
		}
	})
}

// txQueryP runs one parameterised statement in tx and drains it.
func txQueryP(t *testing.T, tx *LocalTx, q string, params map[string]any) [][]any {
	t.Helper()
	res, err := tx.Run(context.Background(), q, params)
	return drain(t, res, err)
}

// txQueryErr runs one statement in tx and returns its failure, whether it
// fails to plan or while its rows are pulled.
func txQueryErr(tx *LocalTx, q string) error {
	res, err := tx.Run(context.Background(), q, nil)
	if err != nil {
		return err
	}
	defer res.Close()
	for res.Next() {
	}
	return res.Err()
}

// countPrefix counts the committed rows under one tag of the partition.
func countPrefix(t *testing.T, n *Node, tag kv.Tag) int {
	t.Helper()
	c := 0
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(n.PID(), tag), func(_, _ []byte) error {
			c++
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return c
}

func labelCard(t *testing.T, n *Node, label string) uint64 {
	t.Helper()
	id, ok := n.Catalog().LabelID(label)
	if !ok {
		return 0
	}
	return counter(t, n, kv.LabelCardinalityKey(n.PID(), id))
}

func edgeCount(t *testing.T, n *Node, etype string) uint64 {
	t.Helper()
	id, ok := n.Catalog().EdgeTypeID(etype)
	if !ok {
		return 0
	}
	return counter(t, n, kv.EdgeTypeCountKey(n.PID(), id))
}

func TestSetPropertyMapAndPlusMap(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:M {a: 1, b: 2})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:M) SET n += {b: 3, c: 4}")
		rows := txQuery(t, tx, "MATCH (n:M) RETURN n.a, n.b, n.c")
		if len(rows) != 1 || rows[0][0] != int64(1) || rows[0][1] != int64(3) || rows[0][2] != int64(4) {
			t.Fatalf("after +=: rows = %v, want [[1 3 4]]", rows)
		}
		txQuery(t, tx, "MATCH (n:M) SET n = {c: 5, d: 6}")
		commit(t, tx)
		rows = query(t, n, "MATCH (n:M) RETURN n.a, n.b, n.c, n.d")
		if len(rows) != 1 || rows[0][0] != nil || rows[0][1] != nil || rows[0][2] != int64(5) || rows[0][3] != int64(6) {
			t.Fatalf("after =: rows = %v, want [[<nil> <nil> 5 6]]", rows)
		}
		if got := countPrefix(t, n, kv.TagVertexProp); got != 2 {
			t.Fatalf("property rows = %d, want 2", got)
		}

		// A map parameter, whose names are known only when it runs.
		tx = begin(t, n)
		txQueryP(t, tx, "MATCH (n:M) SET n = $m", map[string]any{"m": map[string]any{"e": int64(7), "fresh": "x"}})
		txQueryP(t, tx, "MATCH (n:M) SET n += $m", map[string]any{"m": map[string]any{"g": int64(8)}})
		commit(t, tx)
		rows = query(t, n, "MATCH (n:M) RETURN n.c, n.d, n.e, n.fresh, n.g")
		if len(rows) != 1 || rows[0][0] != nil || rows[0][1] != nil || rows[0][2] != int64(7) ||
			rows[0][3] != "x" || rows[0][4] != int64(8) {
			t.Fatalf("after $m: rows = %v, want [[<nil> <nil> 7 x 8]]", rows)
		}
	})
}

func TestSetNullRemovesTheProperty(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:N {a: 1, b: 2, c: 3, d: 4})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:N) SET n.a = null")
		txQuery(t, tx, "MATCH (n:N) SET n += {b: null}")
		txQuery(t, tx, "MATCH (n:N) REMOVE n.c")
		commit(t, tx)
		rows := query(t, n, "MATCH (n:N) RETURN n.a, n.b, n.c, n.d")
		if len(rows) != 1 || rows[0][0] != nil || rows[0][1] != nil || rows[0][2] != nil || rows[0][3] != int64(4) {
			t.Fatalf("rows = %v, want [[<nil> <nil> <nil> 4]]", rows)
		}
		// Removed, not stored as null.
		if got := countPrefix(t, n, kv.TagVertexProp); got != 1 {
			t.Fatalf("property rows = %d, want 1", got)
		}
	})
}

func TestSetAndRemoveLabels(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:A {k: 1}), (:A {k: 2})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:A) SET n:B:C")
		txQuery(t, tx, "MATCH (n:A) SET n:B") // already there: counted once
		commit(t, tx)
		agree := func(label string, want int64) {
			t.Helper()
			scan := query(t, n, "MATCH (n:"+label+") RETURN count(n)")
			check := query(t, n, "MATCH (n) WHERE n:"+label+" RETURN count(n)")
			if scan[0][0] != want || check[0][0] != want || labelCard(t, n, label) != uint64(want) {
				t.Fatalf("%s: scan %v, label check %v, cardinality %d; want %d",
					label, scan, check, labelCard(t, n, label), want)
			}
		}
		agree("A", 2)
		agree("B", 2)
		agree("C", 2)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:A) WHERE n.k = 1 REMOVE n:A, n:C")
		txQuery(t, tx, "MATCH (n:B) REMOVE n:Nope") // a label nobody has
		commit(t, tx)
		agree("A", 1)
		agree("B", 2)
		agree("C", 1)

		// A rollback changes no counter.
		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:B) SET n:D REMOVE n:B")
		if err := tx.Rollback(context.Background()); err != nil {
			t.Fatal(err)
		}
		agree("B", 2)
		agree("D", 0)
	})
}

func TestDeleteANodeWithRelationshipsFails(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		// The lone node is deletable, and is matched first: a partial
		// delete would remove it before the connected pair refuses.
		txQuery(t, tx, "CREATE (:X {k: 0})")
		txQuery(t, tx, "CREATE (:X {k: 1})-[:R]->(:X {k: 2})")
		commit(t, tx)

		tx = begin(t, n)
		err := txQueryErr(tx, "MATCH (n:X) DELETE n")
		if !errors.Is(err, exec.ErrVertexHasEdges) {
			t.Fatalf("err = %v, want ErrVertexHasEdges", err)
		}
		if err := tx.Commit(context.Background()); err == nil {
			t.Fatal("a commit after the failed DELETE succeeded")
		}
		if rows := query(t, n, "MATCH (n:X) RETURN count(n)"); rows[0][0] != int64(3) {
			t.Fatalf("nodes = %v, want 3", rows)
		}
		if rows := query(t, n, "MATCH (:X)-[r:R]->(:X) RETURN count(r)"); rows[0][0] != int64(1) {
			t.Fatalf("edges = %v, want 1", rows)
		}
		if c := labelCard(t, n, "X"); c != 3 {
			t.Fatalf("cardinality = %d, want 3", c)
		}
		if got := countPrefix(t, n, kv.TagVertexStub); got != 3 {
			t.Fatalf("stubs = %d, want 3", got)
		}
	})
}

// Neo4j checks a deleted node's relationships when the statement is done
// with it, so the idiom that deletes a node's relationships and the node in
// one clause works even when the node has several.
func TestDeletingANodeAndItsRelationshipsInOneClause(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (a:F)-[:R]->(:G), (a)-[:R]->(:G)")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (a:F)-[r]->() DELETE a, r")
		commit(t, tx)
		if rows := query(t, n, "MATCH (n) RETURN count(n)"); rows[0][0] != int64(2) {
			t.Fatalf("nodes = %v, want the 2 G", rows)
		}
		if c := edgeCount(t, n, "R"); c != 0 {
			t.Fatalf("R count = %d, want 0", c)
		}
	})
}

func TestDetachDeleteRemovesBothHalvesOfEveryEdge(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (a:D {k: 1})-[:R]->(b:D {k: 2}), (b)-[:R]->(a), (a)-[:R]->(a), (:D {k: 3})-[:S]->(a)")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:D) WHERE n.k = 1 DETACH DELETE n")
		commit(t, tx)
		if got := countPrefix(t, n, kv.TagAdjOut); got != 0 {
			t.Fatalf("adjacency-out rows = %d, want 0", got)
		}
		if got := countPrefix(t, n, kv.TagAdjIn); got != 0 {
			t.Fatalf("adjacency-in rows = %d, want 0", got)
		}
		if rows := query(t, n, "MATCH (n:D) RETURN n.k ORDER BY n.k"); len(rows) != 2 || rows[0][0] != int64(2) || rows[1][0] != int64(3) {
			t.Fatalf("nodes = %v, want [[2] [3]]", rows)
		}
		if r, s, d := edgeCount(t, n, "R"), edgeCount(t, n, "S"), labelCard(t, n, "D"); r != 0 || s != 0 || d != 2 {
			t.Fatalf("R = %d, S = %d, D = %d; want 0, 0, 2", r, s, d)
		}
	})
}

func TestDeleteARelationship(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (a:E {k: 1})-[:R {w: 1}]->(b:E {k: 2}), (a)-[:R {w: 2}]->(b)")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (:E)-[r:R]->(:E) WHERE r.w = 1 DELETE r")
		commit(t, tx)
		if rows := query(t, n, "MATCH (:E)-[r:R]->(:E) RETURN r.w"); len(rows) != 1 || rows[0][0] != int64(2) {
			t.Fatalf("out: rows = %v, want [[2]]", rows)
		}
		if rows := query(t, n, "MATCH (b:E)<-[r:R]-(:E) RETURN b.k"); len(rows) != 1 || rows[0][0] != int64(2) {
			t.Fatalf("in: rows = %v, want [[2]]", rows)
		}
		if c := edgeCount(t, n, "R"); c != 1 {
			t.Fatalf("R count = %d, want 1", c)
		}

		// Unlabelled, untyped: every relationship, and the nodes stay.
		tx = begin(t, n)
		txQuery(t, tx, "MATCH ()-[r]->() DELETE r")
		commit(t, tx)
		if got := countPrefix(t, n, kv.TagAdjOut) + countPrefix(t, n, kv.TagAdjIn); got != 0 {
			t.Fatalf("adjacency rows = %d, want 0", got)
		}
		if rows := query(t, n, "MATCH (n:E) RETURN count(n)"); rows[0][0] != int64(2) {
			t.Fatalf("nodes = %v, want 2", rows)
		}
	})
}

func TestIncrementInOneStatementReadsBeforeWriting(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:C {x: 0}), (:C {x: 10}), (:C {x: 20})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:C) SET n.x = n.x + 1")
		commit(t, tx)
		rows := query(t, n, "MATCH (n:C) RETURN n.x ORDER BY n.x")
		if len(rows) != 3 || rows[0][0] != int64(1) || rows[1][0] != int64(11) || rows[2][0] != int64(21) {
			t.Fatalf("rows = %v, want [[1] [11] [21]]", rows)
		}
	})
}

// The ext-id dictionary follows the vertex: a deleted vertex leaves no
// mapping (or `MATCH (n:L {id: k})` would find it, and the id could never be
// reused), and SET/REMOVE of the id or of a label move it.
func TestWritesKeepTheExternalIDDictionaryExact(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		count := func(q string) int64 {
			t.Helper()
			return query(t, n, q)[0][0].(int64)
		}
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:P {id: 7})-[:R]->(:P {id: 8})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:P {id: 7}) DETACH DELETE n")
		txQuery(t, tx, "MATCH (n:P {id: 8}) DELETE n")
		commit(t, tx)
		if got := countPrefix(t, n, kv.TagExtID); got != 0 {
			t.Fatalf("ext-id rows after delete = %d, want 0", got)
		}
		if c := count("MATCH (n:P {id: 7}) RETURN count(n)"); c != 0 {
			t.Fatalf("seek on a deleted id found %d", c)
		}
		tx = begin(t, n)
		txQuery(t, tx, "CREATE (:P {id: 7})") // the id is free again
		commit(t, tx)

		// SET moves the mapping; a duplicate is refused.
		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:P {id: 7}) SET n.id = 9")
		commit(t, tx)
		if a, b := count("MATCH (n:P {id: 7}) RETURN count(n)"), count("MATCH (n:P {id: 9}) RETURN count(n)"); a != 0 || b != 1 {
			t.Fatalf("after SET: id 7 finds %d, id 9 finds %d; want 0, 1", a, b)
		}
		tx = begin(t, n)
		txQuery(t, tx, "CREATE (:P {id: 5})")
		commit(t, tx)
		tx = begin(t, n)
		if err := txQueryErr(tx, "MATCH (n:P {id: 9}) SET n.id = 5"); !errors.Is(err, ErrDuplicateExternalID) {
			t.Fatalf("SET to a taken id: err = %v, want ErrDuplicateExternalID", err)
		}
		_ = tx.Rollback(context.Background())

		// A label added carries the id into its dictionary; one removed
		// takes it out. REMOVE of the id drops every mapping.
		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:P {id: 9}) SET n:Q")
		commit(t, tx)
		if c := count("MATCH (n:Q {id: 9}) RETURN count(n)"); c != 1 {
			t.Fatalf("after SET n:Q: seek finds %d, want 1", c)
		}
		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:Q {id: 9}) REMOVE n:P")
		commit(t, tx)
		if c := count("MATCH (n:P {id: 9}) RETURN count(n)"); c != 0 {
			t.Fatalf("after REMOVE n:P: seek finds %d, want 0", c)
		}
		tx = begin(t, n)
		txQuery(t, tx, "MATCH (n:Q {id: 9}) REMOVE n.id")
		commit(t, tx)
		if got := countPrefix(t, n, kv.TagExtID); got != 1 { // only P 5
			t.Fatalf("ext-id rows = %d, want 1", got)
		}
	})
}

// Relationship properties are written in the adjacency-out row: SET of
// one property, = map, += map, a null, and REMOVE, also through a WITH.
func TestSetAndRemoveRelationshipProperties(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		props := func() []any {
			t.Helper()
			rows := query(t, n, "MATCH (:E)-[r:R]->(:E) RETURN r.w, r.x, r.y, r.z")
			if len(rows) != 1 {
				t.Fatalf("rows = %v, want one edge", rows)
			}
			return rows[0]
		}
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:E {k: 1})-[:R {w: 1, x: 2}]->(:E {k: 2})")
		commit(t, tx)

		tx = begin(t, n)
		txQuery(t, tx, "MATCH ()-[r:R]->() SET r.w = 5")
		txQuery(t, tx, "MATCH ()-[r:R]->() SET r += {y: 3, x: null}")
		commit(t, tx)
		if p := props(); p[0] != int64(5) || p[1] != nil || p[2] != int64(3) || p[3] != nil {
			t.Fatalf("after SET/+=: %v, want [5 <nil> 3 <nil>]", p)
		}

		tx = begin(t, n)
		txQuery(t, tx, "MATCH ()-[r:R]->() SET r = {z: 1, w: 6}")
		commit(t, tx)
		if p := props(); p[0] != int64(6) || p[1] != nil || p[2] != nil || p[3] != int64(1) {
			t.Fatalf("after =: %v, want [6 <nil> <nil> 1]", p)
		}

		tx = begin(t, n)
		txQuery(t, tx, "MATCH ()-[r:R]->() SET r.w = null")
		txQuery(t, tx, "MATCH ()-[r:R]->() WITH r AS x REMOVE x.z")
		commit(t, tx)
		if p := props(); p[0] != nil || p[1] != nil || p[2] != nil || p[3] != nil {
			t.Fatalf("after null/REMOVE: %v, want no properties", p)
		}
		// Still one edge, both halves.
		if rows := query(t, n, "MATCH (b:E)<-[:R]-(:E) RETURN b.k"); len(rows) != 1 || rows[0][0] != int64(2) {
			t.Fatalf("in-half: rows = %v, want [[2]]", rows)
		}
		if c := edgeCount(t, n, "R"); c != 1 {
			t.Fatalf("R count = %d, want 1", c)
		}
	})
}

// Labels belong to nodes: SET or REMOVE of a label on a relationship is
// refused by name, at plan time and, through a WITH, at run time.
func TestLabelsOnARelationshipAreRefused(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:E)-[:R {w: 1}]->(:E)")
		commit(t, tx)
		for _, q := range []string{
			"MATCH ()-[r:R]->() SET r:L",
			"MATCH ()-[r:R]->() REMOVE r:L",
			"MATCH ()-[r:R]->() WITH r AS x SET x:L",
			"MATCH ()-[r:R]->() WITH r AS x REMOVE x:L",
		} {
			tx := begin(t, n)
			err := txQueryErr(tx, q)
			if err == nil || !strings.Contains(err.Error(), "relationship") {
				t.Errorf("%s: err = %v, want a refusal naming relationships", q, err)
			}
			_ = tx.Rollback(context.Background())
		}
	})
}

// raceCommits runs a and b in two transactions begun before either commits,
// then commits them in the given order: the first commits, the second gets
// ErrConflict.
func raceCommits(t *testing.T, n *Node, a, b string, aFirst bool) {
	t.Helper()
	ta, tb := begin(t, n), begin(t, n)
	txQuery(t, ta, a)
	txQuery(t, tb, b)
	first, second := ta, tb
	if !aFirst {
		first, second = tb, ta
	}
	if err := first.Commit(context.Background()); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if err := second.Commit(context.Background()); !errors.Is(err, exec.ErrConflict) {
		t.Fatalf("second commit: err = %v, want ErrConflict", err)
	}
}

// The ext-id dictionary depends on the id property AND the labels; a
// write to either races a write to the other, so they conflict instead of
// both landing and leaving a stale or missing entry.
func TestConcurrentSetIDAndSetLabelConflict(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		k := 100
		for _, tc := range []struct{ name, a, b string }{
			{"set id vs set label", "SET n.id = %d", "SET n:Q"},
			{"set id vs remove label", "SET n.id = %d", "REMOVE n:P"},
			{"remove id vs set label", "REMOVE n.id", "SET n:Q"},
			{"set id vs delete", "SET n.id = %d", "DETACH DELETE n"},
		} {
			for _, aFirst := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/aFirst=%v", tc.name, aFirst), func(t *testing.T) {
					k++
					tx := begin(t, n)
					txQuery(t, tx, fmt.Sprintf("CREATE (:P {id: %d})", k))
					commit(t, tx)
					m := fmt.Sprintf("MATCH (n:P {id: %d}) ", k)
					a := tc.a
					if strings.Contains(a, "%d") {
						a = fmt.Sprintf(a, k+100000)
					}
					raceCommits(t, n, m+a, m+tc.b, aFirst)
				})
			}
		}
	})
}

// A relationship property write depends on the edge: two SETs on one edge
// write its out-row and collide, and a SET races a DELETE of the edge.
func TestConcurrentRelationshipWritesConflict(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		i := 0
		for _, tc := range []struct{ name, a, b string }{
			{"set vs set", "MATCH (:%[1]s)-[r:R]->() SET r.w = 2", "MATCH (:%[1]s)-[r:R]->() SET r.x = 3"},
			{"set vs delete", "MATCH (:%[1]s)-[r:R]->() SET r.w = 2", "MATCH (:%[1]s)-[r:R]->() DELETE r"},
			{"remove vs delete", "MATCH (:%[1]s)-[r:R]->() REMOVE r.w", "MATCH (:%[1]s)-[r:R]->() DELETE r"},
			{"set vs detach delete", "MATCH (:%[1]s)-[r:R]->() SET r.w = 2", "MATCH (a:%[1]s) DETACH DELETE a"},
		} {
			for _, aFirst := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/aFirst=%v", tc.name, aFirst), func(t *testing.T) {
					i++
					l := fmt.Sprintf("T%d", i)
					tx := begin(t, n)
					txQuery(t, tx, fmt.Sprintf("CREATE (:%s)-[:R {w: 1}]->(:Other)", l))
					commit(t, tx)
					raceCommits(t, n, fmt.Sprintf(tc.a, l), fmt.Sprintf(tc.b, l), aFirst)
				})
			}
		}
	})
}

// A parameter that cannot be stored fails the write; it does not turn
// into a null and remove the property.
func TestSetToAnUnsupportedParameterFails(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:U {p: 1})-[:R {w: 1}]->(:U {p: 2})")
		commit(t, tx)
		for _, v := range []any{[]any{int64(1), int64(2)}, map[string]any{"a": int64(1)}, int32(3)} {
			for _, q := range []string{
				"MATCH (n:U) SET n.p = $v",
				"MATCH (n:U) SET n += {p: $v}",
				"MATCH ()-[r:R]->() SET r.w = $v",
				"CREATE (:U {p: $v})",
			} {
				tx := begin(t, n)
				res, err := tx.Run(context.Background(), q, map[string]any{"v": v})
				if err == nil {
					for res.Next() {
					}
					err = res.Err()
					res.Close()
				}
				if err == nil || !strings.Contains(err.Error(), "cannot be stored") {
					t.Errorf("%s with %T: err = %v, want a refusal", q, v, err)
				}
				_ = tx.Rollback(context.Background())
			}
		}
		if rows := query(t, n, "MATCH (n:U) RETURN n.p ORDER BY n.p"); len(rows) != 2 || rows[0][0] != int64(1) || rows[1][0] != int64(2) {
			t.Fatalf("rows = %v, want [[1] [2]]", rows)
		}
		if rows := query(t, n, "MATCH ()-[r:R]->() RETURN r.w"); len(rows) != 1 || rows[0][0] != int64(1) {
			t.Fatalf("edge rows = %v, want [[1]]", rows)
		}
	})
}

// REMOVE sees a property name that an earlier clause of the same
// statement registered when it ran.
func TestRemoveSeesANameRegisteredEarlierInTheStatement(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:M)")
		commit(t, tx)
		tx = begin(t, n)
		txQueryP(t, tx, "MATCH (n:M) SET n += $m REMOVE n.fresh",
			map[string]any{"m": map[string]any{"fresh": int64(1), "keep": int64(2)}})
		commit(t, tx)
		if rows := query(t, n, "MATCH (n:M) RETURN n.fresh, n.keep"); len(rows) != 1 || rows[0][0] != nil || rows[0][1] != int64(2) {
			t.Fatalf("rows = %v, want [[<nil> 2]]", rows)
		}
	})
}

// The first `SET n.id` a store ever sees races a `SET n:L` that ran
// before the name `id` existed: the label side still depends on the id
// property, so the two conflict in either commit order.
func TestFirstEverSetIDAndSetLabelConflict(t *testing.T) {
	for _, labelFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("labelCommitsFirst=%v", labelFirst), func(t *testing.T) {
			eachMode(t, func(t *testing.T, n *Node) {
				tx := begin(t, n)
				txQuery(t, tx, "CREATE (:P {k: 1})")
				commit(t, tx)
				if _, ok := n.Catalog().PropID("id"); ok {
					t.Fatal("id is registered already")
				}
				// The label statement runs while `id` is still unknown.
				raceCommits(t, n, "MATCH (n:P) SET n:L", "MATCH (n:P) SET n.id = 7", labelFirst)
			})
		})
	}
}

// one runs a statement in its own transaction and commits it.
func one(t *testing.T, n *Node, q string) [][]any {
	t.Helper()
	tx := begin(t, n)
	rows := txQuery(t, tx, q)
	commit(t, tx)
	return rows
}

// MERGE of a node matches on its labels AND its property map: a node with
// the labels but another value, or the value but not every label, is not
// a match, and the MERGE creates.
func TestMergeNodeMatchesOnLabelsAndProperties(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1, name: 'a'}), (:P {k: 2, name: 'b'})")

		if rows := one(t, n, "MERGE (n:P {k: 1}) RETURN n.name"); len(rows) != 1 || rows[0][0] != "a" {
			t.Fatalf("merge on k=1: rows = %v, want [[a]]", rows)
		}
		if got := labelCard(t, n, "P"); got != 2 {
			t.Fatalf("a matching MERGE created: P = %d, want 2", got)
		}
		if rows := one(t, n, "MERGE (n:P {k: 3}) RETURN n.k, n.name"); len(rows) != 1 || rows[0][0] != int64(3) || rows[0][1] != nil {
			t.Fatalf("merge on k=3: rows = %v, want [[3 <nil>]]", rows)
		}
		if got := labelCard(t, n, "P"); got != 3 {
			t.Fatalf("after merging k=3: P = %d, want 3", got)
		}
		// Every label must match: no P is also a Q.
		one(t, n, "MERGE (n:P:Q {k: 1})")
		if got, q := labelCard(t, n, "P"), labelCard(t, n, "Q"); got != 4 || q != 1 {
			t.Fatalf("after merging (:P:Q {k:1}): P = %d, Q = %d, want 4 and 1", got, q)
		}
		// Every property must match, and a number matches across int and float.
		if rows := one(t, n, "MERGE (n:P {k: 2.0, name: 'b'}) RETURN n.name"); len(rows) != 1 || rows[0][0] != "b" {
			t.Fatalf("merge on k=2.0: rows = %v, want [[b]]", rows)
		}
		one(t, n, "MERGE (n:P {k: 2, name: 'c'})")
		if got := labelCard(t, n, "P"); got != 5 {
			t.Fatalf("after merging (:P {k:2, name:'c'}): P = %d, want 5", got)
		}
		// A MERGE that ends the statement returns no rows.
		if rows := one(t, n, "MERGE (n:P {k: 1})"); len(rows) != 0 {
			t.Fatalf("a final MERGE returned %v", rows)
		}
	})
}

// A later row of one MERGE clause sees the node an earlier row created,
// as in Neo4j: UNWIND [1, 1] creates one node, not two.
func TestMergeSeesWhatEarlierRowsOfTheClauseCreated(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		rows := one(t, n, "UNWIND [1, 1, 2] AS x MERGE (n:P {k: x}) RETURN n.k")
		if len(rows) != 3 {
			t.Fatalf("rows = %v, want 3", rows)
		}
		if got := labelCard(t, n, "P"); got != 2 {
			t.Fatalf("P = %d, want 2", got)
		}
		// The same through the ext-id lookup, and for a relationship.
		one(t, n, "UNWIND [7, 7] AS x MERGE (n:I {id: x})")
		if got := labelCard(t, n, "I"); got != 1 {
			t.Fatalf("I = %d, want 1", got)
		}
		one(t, n, "MATCH (a:P {k: 1}), (b:P {k: 2}) UNWIND [1, 1] AS x MERGE (a)-[:R]->(b)")
		if got := edgeCount(t, n, "R"); got != 1 {
			t.Fatalf("R = %d, want 1", got)
		}
	})
}

func TestMergeNodeCreatesWithOnCreateSet(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		const q = "MERGE (n:P {k: 1}) ON CREATE SET n.created = true, n:New ON MATCH SET n.seen = true " +
			"RETURN n.created, n.seen"
		if rows := one(t, n, q); len(rows) != 1 || rows[0][0] != true || rows[0][1] != nil {
			t.Fatalf("first MERGE: rows = %v, want [[true <nil>]]", rows)
		}
		if got := labelCard(t, n, "New"); got != 1 {
			t.Fatalf("ON CREATE SET n:New: New = %d, want 1", got)
		}
		if rows := one(t, n, q); len(rows) != 1 || rows[0][0] != true || rows[0][1] != true {
			t.Fatalf("second MERGE: rows = %v, want [[true true]]", rows)
		}
		if got := labelCard(t, n, "P"); got != 1 {
			t.Fatalf("P = %d, want 1", got)
		}
	})
}

// ON MATCH SET runs once for every node the MERGE matched, and MERGE
// returns one row per match.
func TestMergeNodeOnMatchSet(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1}), (:P {k: 1}), (:P {k: 2})")
		rows := one(t, n, "MERGE (n:P {k: 1}) ON CREATE SET n.made = true ON MATCH SET n.hits = 1 RETURN n.hits, n.made")
		if len(rows) != 2 {
			t.Fatalf("rows = %v, want 2", rows)
		}
		for _, r := range rows {
			if r[0] != int64(1) || r[1] != nil {
				t.Fatalf("rows = %v, want hits 1 and no made", rows)
			}
		}
		if rows := query(t, n, "MATCH (n:P) WHERE n.hits = 1 RETURN count(n)"); rows[0][0] != int64(2) {
			t.Fatalf("committed hits: %v, want 2", rows)
		}
		if got := labelCard(t, n, "P"); got != 3 {
			t.Fatalf("P = %d, want 3", got)
		}
	})
}

// A relationship MERGE between bound nodes matches an edge of that type
// and those properties; run twice it leaves one edge.
func TestMergeRelationshipBetweenBoundNodes(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1}), (:P {k: 2})")
		const q = "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (a)-[r:R {w: 1}]->(b) " +
			"ON CREATE SET r.made = 1 ON MATCH SET r.hits = 1 RETURN r.made, r.hits"
		if rows := one(t, n, q); len(rows) != 1 || rows[0][0] != int64(1) || rows[0][1] != nil {
			t.Fatalf("first MERGE: rows = %v, want [[1 <nil>]]", rows)
		}
		if rows := one(t, n, q); len(rows) != 1 || rows[0][0] != int64(1) || rows[0][1] != int64(1) {
			t.Fatalf("second MERGE: rows = %v, want [[1 1]]", rows)
		}
		if got := edgeCount(t, n, "R"); got != 1 {
			t.Fatalf("R = %d, want 1", got)
		}
		// The same edge, written from the other end and undirected.
		one(t, n, "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (b)<-[:R {w: 1}]-(a)")
		one(t, n, "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (b)-[:R]-(a)")
		if got := edgeCount(t, n, "R"); got != 1 {
			t.Fatalf("after the reversed and undirected MERGEs: R = %d, want 1", got)
		}
		// The direction counts: b->a is another edge, and so is another w.
		one(t, n, "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (b)-[:R]->(a)")
		one(t, n, "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (a)-[:R {w: 2}]->(b)")
		if got := edgeCount(t, n, "R"); got != 3 {
			t.Fatalf("R = %d, want 3", got)
		}
		rows := query(t, n, "MATCH (a:P)-[r:R]->(b:P) RETURN a.k, b.k, r.w, r.hits ORDER BY a.k, r.w")
		if len(rows) != 3 || rows[0][2] != int64(1) || rows[0][3] != int64(1) || rows[1][2] != int64(2) ||
			rows[2][0] != int64(2) || rows[2][1] != int64(1) {
			t.Fatalf("edges = %v", rows)
		}
	})
}

// An unbound end of a relationship MERGE is part of the pattern, as in
// Neo4j: it is matched with the edge or created with it, never taken from
// some other node that happens to look the same.
func TestMergeRelationshipCreatesItsUnboundEnds(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1}), (:C {name: 'x'})")
		const q = "MATCH (a:P {k: 1}) MERGE (a)-[:S]->(c:C {name: 'x'}) RETURN c.name"
		for i := 0; i < 2; i++ {
			if rows := one(t, n, q); len(rows) != 1 || rows[0][0] != "x" {
				t.Fatalf("run %d: rows = %v, want [[x]]", i, rows)
			}
		}
		// The free-standing C{x} was not used: the first MERGE made a second.
		if got, s := labelCard(t, n, "C"), edgeCount(t, n, "S"); got != 2 || s != 1 {
			t.Fatalf("C = %d, S = %d, want 2 and 1", got, s)
		}
		// Neither end bound: the whole pattern, then a match.
		for i := 0; i < 2; i++ {
			one(t, n, "MERGE (x:X {k: 1})-[:T]->(y:Y)")
		}
		if x, y, tt := labelCard(t, n, "X"), labelCard(t, n, "Y"), edgeCount(t, n, "T"); x != 1 || y != 1 || tt != 1 {
			t.Fatalf("X = %d, Y = %d, T = %d, want 1 each", x, y, tt)
		}
		// Undirected, it is created left to right.
		one(t, n, "MERGE (x:U1)-[:B]-(y:U2)")
		if rows := query(t, n, "MATCH (:U1)-[r:B]->(:U2) RETURN count(r)"); rows[0][0] != int64(1) {
			t.Fatalf("undirected MERGE: U1->U2 edges = %v, want 1", rows)
		}
		// A self-loop on one unbound node.
		for i := 0; i < 2; i++ {
			one(t, n, "MERGE (z:Z)-[:L]->(z)")
		}
		if z, l := labelCard(t, n, "Z"), edgeCount(t, n, "L"); z != 1 || l != 1 {
			t.Fatalf("Z = %d, L = %d, want 1 each", z, l)
		}
		if rows := query(t, n, "MATCH (z:Z)-[:L]->(w) RETURN count(w)"); rows[0][0] != int64(1) {
			t.Fatalf("self-loop: %v", rows)
		}
	})
}

// A label nobody has used is registered by a MERGE that creates; in the
// match part it simply matches nothing.
func TestMergeOnANewLabelCreates(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		if _, ok := n.Catalog().LabelID("Brand"); ok {
			t.Fatal("Brand is registered already")
		}
		if rows := one(t, n, "MERGE (n:Brand {k: 1}) RETURN n.k"); len(rows) != 1 || rows[0][0] != int64(1) {
			t.Fatalf("rows = %v, want [[1]]", rows)
		}
		if got := labelCard(t, n, "Brand"); got != 1 {
			t.Fatalf("Brand = %d, want 1", got)
		}
		one(t, n, "CREATE (:P {k: 1})")
		one(t, n, "MATCH (a:P) MERGE (a)-[:NEWTYPE]->(:Fresh)")
		if f, e := labelCard(t, n, "Fresh"), edgeCount(t, n, "NEWTYPE"); f != 1 || e != 1 {
			t.Fatalf("Fresh = %d, NEWTYPE = %d, want 1 each", f, e)
		}
	})
}

func TestMergeRefusesWhatNeo4jRefuses(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1})")
		for _, tc := range []struct{ q, want string }{
			{"MERGE (n:P {k: null})", "null"},
			{"WITH null AS a MATCH (b:P) MERGE (a)-[:R]->(b)", "null"},
		} {
			tx := begin(t, n)
			err := txQueryErr(tx, tc.q)
			_ = tx.Rollback(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%q: err = %v, want one naming %q", tc.q, err, tc.want)
			}
		}
		if got := labelCard(t, n, "P"); got != 1 {
			t.Fatalf("P = %d, want 1", got)
		}
		// Outside a transaction a MERGE is refused, not run read-only.
		if _, err := n.Run(context.Background(), "MERGE (n:P {k: 2})", nil); err == nil ||
			!strings.Contains(err.Error(), "write transaction") {
			t.Fatalf("read-only MERGE: err = %v", err)
		}
	})
}

// Without an `id`, nothing makes a node unique: two transactions that
// MERGE the same node concurrently both create it, as Neo4j does without
// a uniqueness constraint (spec non-goal).
func TestConcurrentMergesWithoutAnIDMayBothCreate(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:Seed)")
		ta, tb := begin(t, n), begin(t, n)
		txQuery(t, ta, "MERGE (n:P {k: 1})")
		txQuery(t, tb, "MERGE (n:P {k: 1})")
		commit(t, ta)
		commit(t, tb)
		if got := labelCard(t, n, "P"); got != 2 {
			t.Fatalf("P = %d, want 2", got)
		}
	})
}

// With an `id` and a label, the ext-id dictionary makes the node unique:
// of two transactions that MERGE it concurrently, one commits and the
// other fails, never two nodes with one id.
func TestConcurrentMergesOfOneExternalIDDoNotDuplicate(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:Seed)")
		for round := 0; round < 10; round++ {
			q := fmt.Sprintf("MERGE (n:P {id: %d}) ON CREATE SET n.who = $who", round)
			ta, tb := begin(t, n), begin(t, n)
			txQueryP(t, ta, q, map[string]any{"who": "a"})
			txQueryP(t, tb, q, map[string]any{"who": "b"})
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i, x := range []*LocalTx{ta, tb} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs[i] = x.Commit(context.Background())
				}()
			}
			wg.Wait()
			ok := 0
			for _, err := range errs {
				switch {
				case err == nil:
					ok++
				case errors.Is(err, exec.ErrConflict), errors.Is(err, ErrDuplicateExternalID):
				default:
					t.Fatalf("round %d: unexpected error %v", round, err)
				}
			}
			if ok != 1 {
				t.Fatalf("round %d: %d committed, want exactly 1 (errs %v)", round, ok, errs)
			}
			rows := query(t, n, fmt.Sprintf("MATCH (n:P) WHERE n.id = %d RETURN count(n)", round))
			if rows[0][0] != int64(1) {
				t.Fatalf("round %d: %v nodes with the id, want 1", round, rows)
			}
		}
		if got := labelCard(t, n, "P"); got != 10 {
			t.Fatalf("P = %d, want 10", got)
		}
	})
}

// A relationship has no id, so nothing makes it unique: two transactions
// that MERGE one relationship between the same bound nodes concurrently
// both create it, as in Neo4j (creating an edge only reads its ends'
// stubs, so the two do not conflict).
func TestConcurrentRelationshipMergesMayBothCreate(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {k: 1}), (:P {k: 2})")
		const q = "MATCH (a:P {k: 1}), (b:P {k: 2}) MERGE (a)-[:R]->(b)"
		ta, tb := begin(t, n), begin(t, n)
		txQuery(t, ta, q)
		txQuery(t, tb, q)
		commit(t, ta)
		commit(t, tb)
		if got := edgeCount(t, n, "R"); got != 2 {
			t.Fatalf("R = %d, want 2", got)
		}
	})
}

// An integer id is unique per label: a MERGE whose id another node of
// that label holds, but whose other labels or properties that node lacks,
// does not match it, and creating would duplicate the id, so the MERGE
// fails, as in Neo4j with a uniqueness constraint.
func TestMergeOfAnIDHeldByANonMatchingNodeFails(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		one(t, n, "CREATE (:P {id: 5, k: 1}), (:A)")
		for _, q := range []string{
			"MERGE (n:P:Q {id: 5})",
			"MERGE (n:P {id: 5, k: 2})",
			"MATCH (a:A) MERGE (a)-[:R]->(b:P {id: 5, k: 2})",
		} {
			tx := begin(t, n)
			err := txQueryErr(tx, q)
			_ = tx.Rollback(context.Background())
			if !errors.Is(err, ErrDuplicateExternalID) {
				t.Fatalf("%q: err = %v, want ErrDuplicateExternalID", q, err)
			}
		}
		if got := labelCard(t, n, "P"); got != 1 {
			t.Fatalf("P = %d, want 1", got)
		}
	})
}

// An unmanaged single node has no timestamps to commit at: its Cypher
// write statements are refused by the setting's name, before the write
// registers a name, and its reads keep working.
func TestCypherWritesOnAnUnmanagedSingleNodeAreRefusedByName(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1, Managed: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.WritesSupported(); !errors.Is(err, exec.ErrWritesUnsupported) {
		t.Fatalf("WritesSupported = %v, want ErrWritesUnsupported", err)
	}

	tx := begin(t, n)
	if rows := txQuery(t, tx, "MATCH (p) RETURN count(p)"); len(rows) != 1 {
		t.Fatalf("read: rows = %v, want one", rows)
	}
	res, err := tx.Run(context.Background(), "CREATE (:Person {name:'A'})", nil)
	if err == nil {
		for res.Next() {
		}
		err = res.Err()
		res.Close()
	}
	if !errors.Is(err, exec.ErrWritesUnsupported) || !strings.Contains(err.Error(), "managed_store") {
		t.Fatalf("CREATE on an unmanaged store = %v, want ErrWritesUnsupported naming managed_store", err)
	}
	_ = tx.Rollback(context.Background())
	if _, ok := n.Catalog().LabelID("Person"); ok {
		t.Error("a refused write registered its label")
	}
	if rows := query(t, n, "MATCH (p) RETURN count(p)"); len(rows) != 1 || rows[0][0] != int64(0) {
		t.Fatalf("after the refused write: rows = %v, want [[0]]", rows)
	}
}

// A read over Bolt on an unmanaged single node still answers: the session's
// transaction (auto-commit, here) begins, reads and commits.
func TestABoltReadOnAnUnmanagedSingleNodeSucceeds(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1, Managed: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	ctx := context.Background()
	tx, err := n.Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := runIn(t, tx, "MATCH (p) RETURN count(p)"); err != nil {
		t.Fatalf("a Bolt read on an unmanaged store: %v", err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("committing a read on an unmanaged store: %v", err)
	}
}

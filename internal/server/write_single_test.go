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

// eachMode runs a test against a managed and an unmanaged single node: the
// two commit paths differ (a local counter and our own version check, or
// Badger's oracle), and both must give the same answers.
func eachMode(t *testing.T, fn func(t *testing.T, n *Node)) {
	for _, m := range []struct {
		name    string
		managed bool
	}{{"managed", true}, {"unmanaged", false}} {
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
	tx, err := n.Begin(context.Background())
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

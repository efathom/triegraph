package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"triegraph/internal/bolt"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// rowsUnder counts stored rows under prefix at latest.
func rowsUnder(t *testing.T, n *Node, prefix []byte) int {
	t.Helper()
	c := 0
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(prefix, func(_, _ []byte) error { c++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	return c
}

func vidPrefix(pid uint32, tag kv.Tag, vid uint64) []byte {
	return binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(pid, tag), vid)
}

// A vertex delete and a concurrent write that depends on the vertex
// existing cannot both commit, in either commit order, and nothing is left
// dangling: no edge half, no label row, no property row of a deleted
// vertex.
func TestADeleteAndADependentWriteDoNotBothCommit(t *testing.T) {
	writes := map[string]func(tx *LocalTx, n *Node, v, other uint64) error{
		"edge": func(tx *LocalTx, n *Node, v, other uint64) error {
			et, _ := n.Catalog().EnsureEdgeType("R")
			_, err := tx.CreateEdge(other, v, et, nil)
			return err
		},
		"prop": func(tx *LocalTx, n *Node, v, _ uint64) error {
			p, _ := n.Catalog().EnsureProp("x")
			return tx.SetProp(v, p, exec.Int(1))
		},
		"label": func(tx *LocalTx, n *Node, v, _ uint64) error {
			l, _ := n.Catalog().EnsureLabel("Extra")
			return tx.AddLabels(v, []uint16{l})
		},
	}
	for name, write := range writes {
		for _, deleteFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/deleteFirst=%v", name, deleteFirst), func(t *testing.T) {
				eachMode(t, func(t *testing.T, n *Node) {
					tx := begin(t, n)
					txQuery(t, tx, "CREATE (:P {name:'v'}), (:P {name:'o'})")
					commit(t, tx)
					v, other := vidByName(t, n, "v"), vidByName(t, n, "o")

					td, tc := begin(t, n), begin(t, n)
					if err := td.DeleteVertex(v, true); err != nil {
						t.Fatal(err)
					}
					if err := write(tc, n, v, other); err != nil {
						t.Fatal(err)
					}
					first, second := td, tc
					if !deleteFirst {
						first, second = tc, td
					}
					if err := first.Commit(context.Background()); err != nil {
						t.Fatalf("first commit: %v", err)
					}
					if err := second.Commit(context.Background()); !errors.Is(err, exec.ErrConflict) {
						t.Fatalf("second commit: err = %v, want ErrConflict", err)
					}
					if deleteFirst {
						pid := n.PID()
						for _, tag := range []kv.Tag{kv.TagAdjOut, kv.TagAdjIn, kv.TagVertexProp, kv.TagVertexStub} {
							if c := rowsUnder(t, n, vidPrefix(pid, tag, v)); c != 0 {
								t.Fatalf("tag %d: %d rows of the deleted vertex left", tag, c)
							}
						}
						if c := rowsUnder(t, n, vidPrefix(pid, kv.TagAdjOut, other)); c != 0 {
							t.Fatalf("a dangling out-edge to the deleted vertex is left")
						}
						if rows := query(t, n, "MATCH (p:P) RETURN count(p)"); rows[0][0] != int64(1) {
							t.Fatalf("P count = %v, want 1", rows)
						}
					}
				})
			})
		}
	}
}

func vidByName(t *testing.T, n *Node, name string) uint64 {
	t.Helper()
	p, ok := n.Catalog().PropID("name")
	if !ok {
		t.Fatal("no name property")
	}
	var out uint64
	found := false
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(n.PID(), kv.TagVertexProp), func(k, v []byte) error {
			vid, _ := kv.OwnerVID(k)
			if k[len(k)-2] == byte(p>>8) && k[len(k)-1] == byte(p) && string(v[1:]) == name {
				out, found = vid, true
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatalf("no vertex named %q", name)
	}
	return out
}

// A read after a write in the same statement sees the write, on every
// access path: a label scan and an unlabelled scan.
func TestAReadAfterAWriteInOneStatementSeesIt(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:P)")
		commit(t, tx)

		tx = begin(t, n)
		defer func() { _ = tx.Rollback(context.Background()) }()
		for _, c := range []struct {
			q    string
			want int64
		}{
			{"CREATE (:P) WITH 1 AS x MATCH (n:P) RETURN count(n)", 2},
			{"CREATE (:P) WITH 1 AS x MATCH (n) RETURN count(n)", 3},
		} {
			rows := txQuery(t, tx, c.q)
			if len(rows) != 1 || rows[0][0] != c.want {
				t.Fatalf("%s: rows = %v, want %d", c.q, rows, c.want)
			}
		}
	})
}

// A statement that failed leaves the transaction failed: a commit after
// it refuses rather than landing the statement's partial writes. Here the
// first node of the pattern is buffered before the second node's
// properties fail to evaluate.
func TestACommitAfterAFailedStatementIsRefused(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		res, err := tx.Run(context.Background(), "CREATE (:Q)-[:R]->(:Q {n: count(*)})", nil)
		if err != nil {
			t.Fatal(err)
		}
		for res.Next() {
		}
		if res.Err() == nil {
			t.Fatal("the statement did not fail")
		}
		res.Close()
		err = tx.Commit(context.Background())
		if err == nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("commit err = %v, want the transaction's failure", err)
		}
		if rows := query(t, n, "MATCH (q:Q) RETURN count(q)"); rows[0][0] != int64(0) {
			t.Fatalf("Q = %v, want 0", rows)
		}
	})
}

// A transaction whose TxWriter call failed partway refuses to commit.
func TestACommitAfterAFailedWriteIsRefused(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		et, _ := n.Catalog().EnsureEdgeType("R")
		if _, err := tx.CreateEdge(1<<40, 1<<41, et, nil); err == nil {
			t.Fatal("an edge between missing vertices was created")
		}
		l, _ := n.Catalog().EnsureLabel("Q")
		if _, err := tx.CreateVertex([]uint16{l}, nil); err == nil {
			t.Fatal("a write after a failed one was accepted")
		}
		err := tx.Commit(context.Background())
		if err == nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("commit err = %v, want the transaction's failure", err)
		}
		if rows := query(t, n, "MATCH (q:Q) RETURN count(q)"); rows[0][0] != int64(0) {
			t.Fatalf("Q = %v, want 0", rows)
		}
	})
}

// Two relationships bound to different parallel edges between one pair
// are distinct, and are both returned; the same edge twice is not.
func TestRelationshipUniquenessComparesEdges(t *testing.T) {
	n := openTestNode(t)
	seedKnows(t, n)
	rows := query(t, n, "MATCH (x:Person {name:'A'})-[r:KNOWS]->(y)<-[s:KNOWS]-(z) RETURN count(*)")
	if len(rows) != 1 || rows[0][0] != int64(2) {
		t.Fatalf("count = %v, want 2 (r and s on different parallel edges)", rows)
	}
}

// Every edge has its own Bolt id, including edges written before edges had
// sequence numbers (all seq 0).
func TestBoltRelationshipIDsAreUniquePerEdge(t *testing.T) {
	n := openTestNode(t)
	seedKnows(t, n)
	et, _ := n.Catalog().EdgeTypeID("KNOWS")
	if err := n.Write(func(x *kv.Txn) error {
		for _, p := range [][2]uint64{{1, 3}, {3, 1}} {
			if err := x.SetEdgeLocal(n.PID(), p[0], et, p[1], 0, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for _, r := range query(t, n, "MATCH (a)-[r:KNOWS]->(b) RETURN r") {
		id := r[0].(bolt.Relationship).ID
		if seen[id] {
			t.Fatalf("relationship id %d repeats", id)
		}
		seen[id] = true
	}
	if len(seen) != 5 {
		t.Fatalf("relationships = %d, want 5", len(seen))
	}
}

// A self-loop is one edge: an undirected expansion binds it once.
func TestAnUndirectedExpansionBindsASelfLoopOnce(t *testing.T) {
	n := openTestNode(t)
	_, b, _ := seedKnows(t, n)
	et, _ := n.Catalog().EdgeTypeID("KNOWS")
	if err := n.Write(func(x *kv.Txn) error { return x.SetEdgeLocal(n.PID(), b, et, b, 9, nil) }); err != nil {
		t.Fatal(err)
	}
	rows := query(t, n, "MATCH (b:Person {name:'B'})-[r:KNOWS]-(x) RETURN count(r)")
	if rows[0][0] != int64(4) { // two from A, one to C, the loop once
		t.Fatalf("count = %v, want 4", rows)
	}
}

// The buffer answers a range in key order whatever order it was written
// in, a later write to a key replacing the earlier one.
func TestALocalBufferRangesInKeyOrder(t *testing.T) {
	b := newLocalBuffer()
	for _, k := range []string{"p/c", "q/a", "p/a", "p/b", "o/z"} {
		b.set([]byte(k), []byte(k))
	}
	b.del([]byte("p/b"))
	got := b.Range([]byte("p/"))
	if len(got) != 3 || string(got[0].Key) != "p/a" || !got[1].Delete || string(got[2].Key) != "p/c" {
		t.Fatalf("Range = %+v", got)
	}
	ops, _, _, _ := b.freeze(1)
	for i := 1; i < len(ops); i++ {
		if string(ops[i-1].Key) >= string(ops[i].Key) {
			t.Fatalf("freeze out of order: %q before %q", ops[i-1].Key, ops[i].Key)
		}
	}
}

// Edge creates on one vertex (a supernode) depend on it existing but do
// not write anything of it: concurrent ones all commit.
func TestConcurrentEdgeCreatesOnOneVertexBothCommit(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:P {name:'hub'}), (:P {name:'a'}), (:P {name:'b'})")
		commit(t, tx)
		hub, a, b := vidByName(t, n, "hub"), vidByName(t, n, "a"), vidByName(t, n, "b")
		et, _ := n.Catalog().EnsureEdgeType("R")

		t1, t2 := begin(t, n), begin(t, n)
		if _, err := t1.CreateEdge(a, hub, et, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := t2.CreateEdge(hub, b, et, nil); err != nil {
			t.Fatal(err)
		}
		commit(t, t1)
		commit(t, t2)
		if rows := query(t, n, "MATCH (x:P)-[r:R]->(y:P) RETURN count(r)"); rows[0][0] != int64(2) {
			t.Fatalf("edges = %v, want 2", rows)
		}
	})
}

// SETs of different properties of one vertex write different keys and
// both commit; two SETs of the same property still conflict.
func TestConcurrentSetsOnDifferentPropsOfOneVertexBothCommit(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		txQuery(t, tx, "CREATE (:P {name:'v'})")
		commit(t, tx)
		v := vidByName(t, n, "v")
		x, _ := n.Catalog().EnsureProp("x")
		y, _ := n.Catalog().EnsureProp("y")

		t1, t2 := begin(t, n), begin(t, n)
		if err := t1.SetProp(v, x, exec.Int(1)); err != nil {
			t.Fatal(err)
		}
		if err := t2.SetProp(v, y, exec.Int(2)); err != nil {
			t.Fatal(err)
		}
		commit(t, t1)
		commit(t, t2)
		rows := query(t, n, "MATCH (p:P) RETURN p.x, p.y")
		if len(rows) != 1 || rows[0][0] != int64(1) || rows[0][1] != int64(2) {
			t.Fatalf("rows = %v, want [[1 2]]", rows)
		}

		t1, t2 = begin(t, n), begin(t, n)
		if err := t1.SetProp(v, x, exec.Int(3)); err != nil {
			t.Fatal(err)
		}
		if err := t2.SetProp(v, x, exec.Int(4)); err != nil {
			t.Fatal(err)
		}
		commit(t, t1)
		if err := t2.Commit(context.Background()); !errors.Is(err, exec.ErrConflict) {
			t.Fatalf("same-prop second commit: err = %v, want ErrConflict", err)
		}
	})
}

// A write statement nobody pulled still lands on commit: drivers commonly
// run a CREATE and commit without reading its (empty) result.
func TestACommitLandsAnUnpulledWrite(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		if _, err := tx.Run(context.Background(), "CREATE (:Zq)", nil); err != nil {
			t.Fatal(err)
		}
		commit(t, tx)
		tx = begin(t, n)
		defer func() { _ = tx.Rollback(context.Background()) }()
		if rows := txQuery(t, tx, "MATCH (z:Zq) RETURN count(z)"); rows[0][0] != int64(1) {
			t.Fatalf("Zq = %v, want 1", rows)
		}
	})
}

// A statement that fails only when commit drains it still refuses the
// commit, and lands nothing.
func TestACommitRefusesAnUnpulledStatementThatFails(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		tx := begin(t, n)
		if _, err := tx.Run(context.Background(), "CREATE (:Q)-[:R]->(:Q {n: count(*)})", nil); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(context.Background()); err == nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("commit err = %v, want the statement's failure", err)
		}
		if rows := query(t, n, "MATCH (q:Q) RETURN count(q)"); rows[0][0] != int64(0) {
			t.Fatalf("Q = %v, want 0", rows)
		}
	})
}

// Every row's write happens once, whatever the statement reads after its
// first write and however few rows it returns (Neo4j's semantics).
func TestAStatementsWritesAreEagerAndUnlimited(t *testing.T) {
	const threeA, graph = "CREATE (:A), (:A), (:A)", "CREATE (:A)-[:R]->(:B)"
	for _, c := range []struct {
		setup, q string
		want     int64 // :B vertices after
		rows     int
	}{
		{threeA + ", (:B)", "MATCH (a:A) SET a.x = 1 WITH a MERGE (b:B) CREATE (:B)", 4, 0},
		{graph, "MATCH (a:A) SET a.x = 1 WITH a UNWIND [1, 2] AS i MATCH (a)-[:R]->(b) CREATE (a)-[:R]->(:B)", 3, 0},
		{threeA + ", (:B)", "MATCH (a:A) CREATE (:B) WITH a MATCH (b:B) WITH b LIMIT 2 CREATE (:B)", 6, 0},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x CREATE (b:B) RETURN b LIMIT 1", 3, 1},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x CREATE (b:B) RETURN b LIMIT 0", 3, 0},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x CREATE (b:B) RETURN b ORDER BY x SKIP 1 LIMIT 1", 3, 1},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x CREATE (b:B) WITH b LIMIT 1 SET b.y = 1", 3, 0},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x CREATE (b:B) WITH b LIMIT 0 SET b.y = 1", 3, 0},
		{"CREATE (:A)", "UNWIND [1, 2, 3] AS x MERGE (b:B {x: x}) WITH b LIMIT 1 RETURN b LIMIT 0", 3, 0},
	} {
		t.Run(c.q, func(t *testing.T) {
			eachMode(t, func(t *testing.T, n *Node) {
				tx := begin(t, n)
				txQuery(t, tx, c.setup)
				commit(t, tx)
				tx = begin(t, n)
				if rows := txQuery(t, tx, c.q); len(rows) != c.rows {
					t.Errorf("%d rows, want %d", len(rows), c.rows)
				}
				commit(t, tx)
				if rows := query(t, n, "MATCH (b:B) RETURN count(b)"); rows[0][0] != c.want {
					t.Errorf("%v :B, want %d", rows[0][0], c.want)
				}
			})
		})
	}
}

// A clause sees the clauses before it finished on every row: what one row
// reads must not depend on how far the others have got. It matters when one
// node is in several rows.
func TestAClauseReadsWhatTheOnesBeforeItWrote(t *testing.T) {
	const (
		threeA = "CREATE (:A {v: 0}), (:A {v: 0}), (:A {v: 0})"
		chain  = "CREATE (x:A {v: 0}), (y:A {v: 0}), (z:A {v: 0}) CREATE (x)-[:R]->(y) CREATE (y)-[:R]->(z)"
		pairs  = "MATCH (a:A), (b:A) "
	)
	for _, c := range []struct {
		setup, q, check string
		want            int64
	}{
		{threeA, pairs + "SET a.v = a.v + 1 SET b.w = a.v", "MATCH (n:A) RETURN sum(n.w)", 9},
		{threeA, pairs + "SET a.v = a.v + 1 SET b += {w: a.v}", "MATCH (n:A) RETURN sum(n.w)", 9},
		{threeA, pairs + "SET a.v = a.v + 1 WITH a, b CREATE (:C {v: b.v})", "MATCH (n:C) RETURN sum(n.v)", 27},
		{threeA, pairs + "SET a.v = a.v + 1 CREATE (a)-[:R {v: b.v}]->(:C)", "MATCH ()-[r:R]->() RETURN sum(r.v)", 27},
		{threeA, pairs + "SET a.v = a.v + 1 MERGE (:C {v: b.v})", "MATCH (n:C) RETURN sum(n.v)", 3},
		{threeA, pairs + "SET a.v = a.v + 1 WITH b.v AS v CREATE (:C {v: v})", "MATCH (n:C) RETURN sum(n.v)", 27},
		{threeA, pairs + "SET a.v = a.v + 1 WITH b WHERE b.v = 3 CREATE (:C)", "MATCH (n:C) RETURN count(n)", 9},
		{threeA, pairs + "REMOVE a.v WITH b WHERE b.v IS NULL CREATE (:C)", "MATCH (n:C) RETURN count(n)", 9},
		{threeA, pairs + "SET a:L WITH b WHERE b:L CREATE (:C)", "MATCH (n:C) RETURN count(n)", 9},
		{threeA, pairs + "REMOVE a:A WITH b WHERE b:A CREATE (:C)", "MATCH (n:C) RETURN count(n)", 0},
		{threeA, pairs + "MERGE (k:K) ON MATCH SET a.v = a.v + 1 WITH b CREATE (:C {v: b.v})", "MATCH (n:C) RETURN sum(n.v)", 24},
		{threeA, "", pairs + "SET a.v = a.v + 1 RETURN sum(b.v)", 27},
		// And does not see the clauses after it.
		{threeA, pairs + "CREATE (:C {v: a.v}) SET a.v = a.v + 1", "MATCH (n:C) RETURN sum(n.v)", 0},
		{threeA, pairs + "SET a.v = a.v + 1 WITH a, b.v AS x SET a.v = x + 10", "MATCH (n:A) RETURN sum(n.v)", 39},
		// The last clause to write a property wins, whichever row it was in.
		{chain, "MATCH (a:A)-[:R]->(b) SET a.v = 1 SET b.v = 2", "MATCH (n:A) RETURN sum(n.v)", 5},
		{chain, "MATCH (a:A)-[:R]->(b) SET a.v = 1 REMOVE b.v", "MATCH (n:A) RETURN sum(n.v)", 1},
	} {
		t.Run(c.q+c.check, func(t *testing.T) {
			eachMode(t, func(t *testing.T, n *Node) {
				tx := begin(t, n)
				txQuery(t, tx, c.setup)
				commit(t, tx)
				tx = begin(t, n)
				if c.q != "" {
					txQuery(t, tx, c.q)
				}
				if rows := txQuery(t, tx, c.check); rows[0][0] != c.want {
					t.Errorf("%v, want %d", rows[0][0], c.want)
				}
				commit(t, tx)
			})
		})
	}
}

// A statement sees every write of the ones before it in its transaction,
// however much of their results has been read; and the rest of those
// results can still be read.
func TestAStatementSeesAPartReadStatementsWrites(t *testing.T) {
	eachMode(t, func(t *testing.T, n *Node) {
		ctx := context.Background()
		tx := begin(t, n)
		first, err := tx.Run(ctx, "UNWIND [1, 2, 3] AS x CREATE (b:B {x: x}) RETURN x", nil)
		if err != nil {
			t.Fatal(err)
		}
		if !first.Next() || first.Row()[0] != int64(1) {
			t.Fatalf("first row: %v", first.Err())
		}
		if rows := txQuery(t, tx, "MATCH (b:B) RETURN count(b)"); rows[0][0] != int64(3) {
			t.Errorf("the next statement sees %v :B, want 3", rows[0][0])
		}
		for _, want := range []int64{2, 3} {
			if !first.Next() || first.Row()[0] != want {
				t.Fatalf("row %d is missing (%v)", want, first.Err())
			}
		}
		if first.Next() || first.Err() != nil {
			t.Errorf("a fourth row, or %v", first.Err())
		}
		commit(t, tx)
	})
}

// A transaction open past the life of the pin under its snapshot reads
// nothing more: what it would read may have been reclaimed.
func TestATransactionOpenTooLongIsRefused(t *testing.T) {
	tx := &ClusterTx{expires: time.Now().Add(-time.Second)}
	if err := tx.live(); !errors.Is(err, exec.ErrTransient) {
		t.Errorf("live() = %v, want exec.ErrTransient", err)
	}
	tx.expires = time.Now().Add(time.Minute)
	if err := tx.live(); err != nil {
		t.Errorf("live() = %v", err)
	}
	if maxTxAge >= pinTTL {
		t.Errorf("a transaction may live %v and its pin only %v", maxTxAge, pinTTL)
	}
}

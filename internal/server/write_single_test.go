package server

import (
	"context"
	"encoding/binary"
	"errors"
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

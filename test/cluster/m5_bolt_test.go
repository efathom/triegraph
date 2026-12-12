package clustertest

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/server"
)

// M5-1 over the wire: a Bolt session's BEGIN/RUN/COMMIT and its bare RUNs
// are real cluster transactions, on the write cluster's placement
// (partition 2 on node 2 alone, so node 1 writes it remotely).

const (
	sigSuccess = 0x70
	sigFailure = 0x7F
	sigRecord  = 0x71
)

// expect reads one message, insists on its signature, and returns its
// metadata.
func (b *boltConn) expect(t *testing.T, want byte) map[string]any {
	t.Helper()
	sig, fields := b.recv(t)
	if sig != want {
		t.Fatalf("got %#x %v, want %#x", sig, fields, want)
	}
	if len(fields) == 0 {
		return nil
	}
	m, _ := fields[0].(map[string]any)
	return m
}

// stmt runs q (RUN + PULL all) in whatever transaction the session is in
// and returns the closing SUCCESS's metadata, skipping the records.
func (b *boltConn) stmt(t *testing.T, q string) map[string]any {
	t.Helper()
	b.send(t, 0x10, q, map[string]any{}, map[string]any{})
	b.expect(t, sigSuccess)
	b.send(t, 0x3F, map[string]any{"n": int64(-1)})
	for {
		sig, fields := b.recv(t)
		switch sig {
		case sigRecord:
			continue
		case sigSuccess:
			m, _ := fields[0].(map[string]any)
			return m
		default:
			t.Fatalf("%q -> %#x %v", q, sig, fields)
		}
	}
}

func (b *boltConn) begin(t *testing.T, mode string) {
	t.Helper()
	m := map[string]any{}
	if mode != "" {
		m["mode"] = mode
	}
	b.send(t, 0x11, m)
	b.expect(t, sigSuccess)
}

// commit sends COMMIT and returns its reply.
func (b *boltConn) commit(t *testing.T) (byte, map[string]any) {
	t.Helper()
	b.send(t, 0x12)
	sig, fields := b.recv(t)
	m, _ := fields[0].(map[string]any)
	return sig, m
}

func TestM5BoltExplicitTransactionCommitsAcrossPartitions(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	conn := dialBolt(t, serveBolt(t, w.c, w.p, 1))
	defer conn.close()

	conn.begin(t, "")
	conn.stmt(t, "MATCH (b:Person {name: 'b'}) CREATE (:Person {name: 'a'})-[:KNOWS]->(b)")
	conn.stmt(t, "CREATE (:Person {name: 'c'})")
	if got := w.query(t, 2, "MATCH (n:Person) RETURN n.name"); len(got) != 1 {
		t.Fatalf("uncommitted writes are visible: %v", got)
	}
	sig, m := conn.commit(t)
	if sig != sigSuccess {
		t.Fatalf("COMMIT -> %#x %v", sig, m)
	}
	if bm, _ := m["bookmark"].(string); !strings.HasPrefix(bm, "triegraph:") {
		t.Errorf("COMMIT bookmark = %v", m["bookmark"])
	}
	// COMMIT's SUCCESS means decided: every node reads both partitions'
	// halves at once, with no wait.
	for _, node := range []uint64{1, 2} {
		if got := names(w.query(t, node, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Errorf("node %d: %v, want [a b c]", node, got)
		}
		if got := names(w.query(t, node, "MATCH (b:Person {name: 'b'})<-[:KNOWS]-(a) RETURN a.name")); !slices.Equal(got, []string{"a"}) {
			t.Errorf("node %d: in-half: %v, want [a]", node, got)
		}
	}
}

func TestM5BoltAutoCommitWrites(t *testing.T) {
	w := startWriteCluster(t)
	conn := dialBolt(t, serveBolt(t, w.c, w.p, 1))
	defer conn.close()

	m := conn.stmt(t, "CREATE (:Person {name: 'a'})")
	if bm, _ := m["bookmark"].(string); !strings.HasPrefix(bm, "triegraph:") {
		t.Errorf("auto-commit SUCCESS = %v, want a bookmark", m)
	}
	if got := names(w.query(t, 2, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"a"}) {
		t.Errorf("after the auto-commit: %v, want [a]", got)
	}
	// A read in a read-only transaction answers; a write in one is the
	// client's access-mode error.
	conn.begin(t, "r")
	conn.stmt(t, "MATCH (n:Person) RETURN n.name")
	conn.send(t, 0x10, "CREATE (:Person {name: 'no'})", map[string]any{}, map[string]any{})
	if f := conn.expect(t, sigFailure); f["code"] != "Neo.ClientError.Statement.AccessMode" {
		t.Errorf("a write in a read-only transaction: %v", f)
	}
}

// A connection closed mid-transaction, after a write statement ran, rolls
// back: nothing becomes visible, and a later transaction writes the same
// rows at once. A transaction's writes are buffered until COMMIT, so no
// lock exists yet here; a drop during COMMIT, the window that does hold
// locks, is internal/bolt's TestADropDuringCommitLetsItDecide.
func TestM5BoltADroppedConnectionRollsBack(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	addr := serveBolt(t, w.c, w.p, 1)

	dropped := dialBolt(t, addr)
	dropped.begin(t, "")
	dropped.stmt(t, "MATCH (b:Person {name: 'b'}) SET b.n = 1 CREATE (:Person {name: 'gone'})-[:KNOWS]->(b)")
	dropped.close()

	if got := names(w.query(t, 2, "MATCH (n:Person) RETURN n.name")); !slices.Equal(got, []string{"b"}) {
		t.Errorf("after the drop: %v, want [b]", got)
	}
	conn := dialBolt(t, addr)
	defer conn.close()
	start := time.Now()
	conn.begin(t, "")
	conn.stmt(t, "MATCH (b:Person {name: 'b'}) SET b.n = 2")
	if sig, m := conn.commit(t); sig != sigSuccess {
		t.Fatalf("a write after the drop: %#x %v", sig, m)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("a write after the drop took %v: something held its rows", d)
	}
	if got := w.query(t, 2, "MATCH (n:Person {name: 'b'})<-[:KNOWS]-(a) RETURN n.n, a"); len(got) != 0 {
		t.Errorf("the dropped edge is visible: %v", got)
	}
	if got := w.query(t, 1, "MATCH (n:Person {name: 'b'}) RETURN n.n"); len(got) != 1 || got[0][0] != int64(2) {
		t.Errorf("b.n = %v, want [[2]]", got)
	}
}

// Two sessions writing one property: the second to commit loses with the
// TransientError the drivers retry.
func TestM5BoltAConflictIsTransient(t *testing.T) {
	w := startWriteCluster(t)
	w.seed(t, 2, 10, w.person, map[uint16]exec.Value{w.name: exec.Str("b")})
	addr := serveBolt(t, w.c, w.p, 1)
	one, two := dialBolt(t, addr), dialBolt(t, addr)
	defer one.close()
	defer two.close()

	one.begin(t, "")
	two.begin(t, "")
	one.stmt(t, "MATCH (b:Person {name: 'b'}) SET b.n = 1")
	two.stmt(t, "MATCH (b:Person {name: 'b'}) SET b.n = 2")
	if sig, m := one.commit(t); sig != sigSuccess {
		t.Fatalf("first commit: %#x %v", sig, m)
	}
	sig, m := two.commit(t)
	if sig != sigFailure || m["code"] != "Neo.TransientError.Transaction.DeadlockDetected" {
		t.Fatalf("second commit: %#x %v, want DeadlockDetected", sig, m)
	}
	if got := w.query(t, 1, "MATCH (n:Person {name: 'b'}) RETURN n.n"); len(got) != 1 || got[0][0] != int64(1) {
		t.Errorf("b.n = %v, want [[1]]", got)
	}
}

// A write transaction on an unmanaged store is refused by name, as the
// error Bolt reports as NotSupported.
func TestM5BeginTxOnAnUnmanagedStoreIsWritesUnsupported(t *testing.T) {
	c, p := expandCluster(t, 2)
	d, err := server.NewDistributed(c.Node(1), p.Client(), server.DistributedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.BeginTx(testCtx(t)); !errors.Is(err, exec.ErrWritesUnsupported) {
		t.Fatalf("BeginTx on an unmanaged store = %v, want ErrWritesUnsupported", err)
	}
}

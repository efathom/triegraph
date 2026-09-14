package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// GATE: the re-route path is correct on a MANAGED store. A prewrite lands
// on a donor; the donor merges into its neighbour; the commit to the old
// owner is refused without applying, and the re-issued commit on the
// acceptor lands with managed history intact — a snapshot read at the
// commit timestamp still finds the value's version.
//
// Explicit partition ids, not directory routing: this harness does not run
// PD heartbeats, so PD never learns about a merge driven directly through
// the nodes. What managed mode changes is how a step APPLIES, and that is
// what this asserts.
func TestAManagedCommitRetriesOntoTheAcceptorAfterAMerge(t *testing.T) {
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(2)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	c := Start(t, 3, 2, WithManagedStore(), WithPD(p))

	// A key in partition 2, which is about to be merged away.
	key := kv.VertexStubKey(1, ShardBounds(1, 2).Lo+1)
	router := &cluster.TxnRouter{Node: c.Leader(2), PD: p.Client()}

	startTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Prewrite(ctx, 2,
		[]txn.Mutation{{Key: key, Value: []byte("moved"), Kind: txn.KindPut}}, key, startTS, 60_000); err != nil {
		t.Fatalf("prewrite on the donor: %v", err)
	}

	// Merge the donor away before the commit, so the commit's route is
	// stale and the step has to be re-issued against the acceptor.
	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "replicas to agree after the merge", func() bool { return converged(t, c, 1) })

	commitTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The sealed donor refuses, and a refusal means NOTHING applied: no
	// replica may hold a decision yet.
	if err := router.Commit(ctx, 2, [][]byte{key}, startTS, commitTS); !errors.Is(err, txn.ErrMoved) {
		t.Fatalf("commit to the sealed donor = %v, want txn.ErrMoved", err)
	}
	for _, n := range c.Nodes() {
		assertNoDecision(t, n, 1, key)
	}

	// Re-issued against the acceptor, it lands everywhere.
	if err := router.Commit(ctx, 1, [][]byte{key}, startTS, commitTS); err != nil {
		t.Fatalf("commit on the acceptor: %v", err)
	}
	Eventually(t, "replicas to agree after the commit", func() bool { return converged(t, c, 1) })
	for _, n := range c.Nodes() {
		assertDecision(t, n, 1, key, startTS, commitTS)
	}

	// The logical read sees it...
	var (
		got   []byte
		found bool
	)
	if err := c.Leader(1).Read(1, func(x *kv.Txn) error {
		got, found, err = txn.Get(x, 1, key, commitTS)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !found || string(got) != "moved" {
		t.Fatalf("read after the re-routed commit = %q,%v; want moved", got, found)
	}

	// ...and so does a MANAGED snapshot read at the commit timestamp: the
	// value kept its version through the merge and the re-route.
	var atCommit []byte
	if err := c.Leader(1).ReadAt(commitTS, 1, func(x *kv.Txn) error {
		v, err := x.Get(kv.DataKey(1, key, startTS))
		if err == nil {
			atCommit = append([]byte(nil), v...)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(atCommit) != "moved" {
		t.Errorf("managed read at commit_ts = %q, want %q: the version did not survive the move",
			atCommit, "moved")
	}
}

// GATE: forwarding works on a managed store. A coordinator on a node that
// hosts nothing forwards its steps to a holder, and the holder's managed
// timestamp source versions them.
func TestAManagedTransactionForwardsFromANonHostingNode(t *testing.T) {
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	c := Start(t, 3, 1, WithManagedStore(), WithPD(p), WithNonHostingNode())

	client := c.Node(4)
	if client.Hosts(1) {
		t.Fatal("the forwarding node hosts the partition; the test proves nothing")
	}
	coord := txn.NewCoordinator(p.Client(), &cluster.TxnRouter{Node: client, PD: p.Client()}, 10_000)
	k := key(1)

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startTS := tx.StartTS()
	tx.Set(k, []byte("forwarded-managed"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("managed commit from a non-hosting node: %v", err)
	}

	rd, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := rd.Get(ctx, k)
	if err != nil || !found || string(got) != "forwarded-managed" {
		t.Fatalf("forwarded managed read = %q,%v,%v", got, found, err)
	}

	// The holder's managed store serves the version it was written at.
	var atCommit []byte
	if err := c.Leader(1).ReadAt(commitTS, 1, func(x *kv.Txn) error {
		v, err := x.Get(kv.DataKey(1, k, startTS))
		if err == nil {
			atCommit = append([]byte(nil), v...)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(atCommit) != "forwarded-managed" {
		t.Errorf("managed read at commit_ts = %q, want %q", atCommit, "forwarded-managed")
	}
}

// assertDecision fails unless the node holds a committed record for key at
// exactly startTS/commitTS.
func assertDecision(t *testing.T, n *cluster.Node, pid uint32, key []byte, startTS, commitTS uint64) {
	t.Helper()
	var ok bool
	if err := n.Read(pid, func(x *kv.Txn) error {
		rec, ts, found, err := txn.LatestWrite(x, pid, key, ^uint64(0))
		ok = err == nil && found && rec.StartTS == startTS && ts == commitTS
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("node %d has no decision for %x at start %d / commit %d", n.ID(), key, startTS, commitTS)
	}
}

// assertNoDecision fails if the node holds any write record for key.
func assertNoDecision(t *testing.T, n *cluster.Node, pid uint32, key []byte) {
	t.Helper()
	var found bool
	if err := n.Read(pid, func(x *kv.Txn) error {
		_, _, f, err := txn.LatestWrite(x, pid, key, ^uint64(0))
		found = err == nil && f
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatalf("node %d holds a decision for %x after a refusal; the step applied anyway", n.ID(), key)
	}
}

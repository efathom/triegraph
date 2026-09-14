package clustertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// GATE: a coordinator on a node that hosts NO partition completes a
// cross-partition transaction by forwarding every step and read to a
// holder. Before the TxnSteps service the first prewrite returned
// ErrNotHosted and no transaction could run on such a node at all.
func TestATransactionForwardsFromANonHostingNode(t *testing.T) {
	c := Start(t, 3, 2, WithNonHostingNode())
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(2)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}

	client := c.Node(4)
	if client.Hosts(1) || client.Hosts(2) {
		t.Fatal("the forwarding node hosts a partition; the test proves nothing")
	}
	coord := txn.NewCoordinator(p.Client(), &cluster.TxnRouter{Node: client, PD: p.Client()}, 10_000)

	a := key(ShardBounds(0, 2).Lo + 1) // partition 1
	b := key(ShardBounds(1, 2).Lo + 1) // partition 2
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startTS := tx.StartTS()
	tx.Set(a, []byte("A"))
	tx.Set(b, []byte("B"))
	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("commit from a non-hosting node: %v", err)
	}

	// Reads from the same node forward the barrier and the read.
	rd, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, k := range map[string][]byte{"a": a, "b": b} {
		got, found, err := rd.Get(ctx, k)
		if err != nil || !found || string(got) != map[string]string{"a": "A", "b": "B"}[name] {
			t.Errorf("%s read from a non-hosting node = %q,%v,%v", name, got, found, err)
		}
	}

	// Both halves land on every voter. The secondary is roll-forward: its
	// commit may still be in flight when Commit returns, so poll rather
	// than assume it landed.
	for _, id := range []uint64{1, 2, 3} {
		n := c.Node(id)
		for name, pid := range map[string]uint32{"a": 1, "b": 2} {
			k := a
			if name == "b" {
				k = b
			}
			Eventually(t, fmt.Sprintf("node %d to hold %s's decision", id, name), func() bool {
				var ok bool
				if err := n.Read(pid, func(x *kv.Txn) error {
					rec, ts, found, err := txn.LatestWrite(x, pid, k, ^uint64(0))
					ok = err == nil && found && rec.StartTS == startTS && ts == commitTS
					return nil
				}); err != nil {
					return false
				}
				return ok
			})
		}
	}
}

// GATE: a resolver on a non-hosting node reaches the primary through a
// holder. A cross-partition transaction is left with its secondary locked;
// reading that secondary must apply CHECK_PRIMARY and the RESOLVE through
// the forwarding service — the primary's decision is read on the node that
// just applied the check, never off a lagging replica.
func TestARemoteResolverResolvesALockAcrossPartitions(t *testing.T) {
	c := Start(t, 3, 2, WithNonHostingNode())
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(2)); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}

	client := c.Node(4)
	router := &cluster.TxnRouter{Node: client, PD: p.Client()}
	a := key(ShardBounds(0, 2).Lo + 1) // partition 1
	b := key(ShardBounds(1, 2).Lo + 1) // partition 2

	startTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Prewrite(ctx, 1,
		[]txn.Mutation{{Key: a, Value: []byte("A"), Kind: txn.KindPut}}, a, startTS, 60_000); err != nil {
		t.Fatalf("forwarded prewrite on the primary: %v", err)
	}
	if err := router.Prewrite(ctx, 2,
		[]txn.Mutation{{Key: b, Value: []byte("B"), Kind: txn.KindPut}}, a, startTS, 60_000); err != nil {
		t.Fatalf("forwarded prewrite on the secondary: %v", err)
	}
	commitTS, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Commit(ctx, 1, [][]byte{a}, startTS, commitTS); err != nil {
		t.Fatalf("forwarded primary commit: %v", err)
	}
	// The coordinator "dies" here: b is still locked and its lock lives on
	// a partition this node does not host.

	rd, err := txn.NewCoordinator(p.Client(), router, 10_000).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := rd.Get(ctx, b)
	if err != nil || !found || string(got) != "B" {
		t.Fatalf("read of the locked secondary = %q,%v,%v; want the committed B", got, found, err)
	}
}

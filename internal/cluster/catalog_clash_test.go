package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// clashingNode is a node with partitions 1 and 2 whose catalogs give id 1
// different property names: routine once each side has created a property
// of its own after a split.
func clashingNode(t *testing.T, n *Node) {
	t.Helper()
	seedVertices(t, n, 1, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
	for pid, name := range map[uint32]string{1: "acceptorProp", 2: "donorProp"} {
		cat, err := catalog.Open(n.Store(), pid)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cat.EnsureProp(name); err != nil {
			t.Fatal(err)
		}
	}
}

// A merge whose rows would be read through the wrong names must not start.
func TestMergeRefusesACatalogClash(t *testing.T) {
	n := singleNode(t)
	clashingNode(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := n.Merge(ctx, 1, 2)
	if !errors.Is(err, ErrCatalogClash) {
		t.Fatalf("Merge over clashing catalogs = %v, want ErrCatalogClash", err)
	}
	for _, want := range []string{"acceptorProp", "donorProp"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	if _, err := n.Range(2); err != nil {
		t.Errorf("the donor is gone after a refused merge: %v", err)
	}
}

// The same check at apply: a clashing command that reaches the log anyway
// (proposed before a catalog changed) is a deterministic verdict that moves
// nothing.
func TestApplyingAClashingMergeIsRejected(t *testing.T) {
	n := openManagedNode(t)
	clashingNode(t, n)
	donorBefore := countVertices(t, n, 2)
	accBefore := countVertices(t, n, 1)
	r := recordEvents(n)
	l1, err := n.NewestAppliedTS(1)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := n.AppliedIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	err = n.applyMerge(1, idx+1, &rpc.MergeCommand{FromPid: 2, StoreTs: l1 + 1000})
	if !raftx.IsRejection(err) || !errors.Is(err, ErrCatalogClash) {
		t.Fatalf("applyMerge = %v, want a rejection wrapping ErrCatalogClash", err)
	}
	if got := countVertices(t, n, 2); got != donorBefore {
		t.Errorf("donor rows %d -> %d", donorBefore, got)
	}
	if got := countVertices(t, n, 1); got != accBefore {
		t.Errorf("acceptor rows %d -> %d", accBefore, got)
	}
	if _, err := n.Range(2); err != nil {
		t.Errorf("the donor's range record is gone: %v", err)
	}
	if got := len(r.topologyOf(1)) + len(r.topologyOf(2)); got != 0 {
		t.Errorf("a rejected merge emitted %d topology events", got)
	}
	if applied, _ := n.AppliedIndex(1); applied != idx+1 {
		t.Errorf("applied index = %d, want the rejected entry recorded (%d)", applied, idx+1)
	}
	cat, _ := catalog.Open(n.Store(), 1)
	if cat.PropName(1) != "acceptorProp" {
		t.Errorf("acceptor's id 1 now names %q", cat.PropName(1))
	}
}

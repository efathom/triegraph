package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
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

// Apply reads no local catalog. Two replicas of one partition can hold
// different catalogs (names are written node-locally), so a split applied
// from the same command must leave the same carried names, rows and ranges
// on both: the command's names, not whatever each replica happened to have.
func TestReplicasWithDifferentCatalogsApplyASplitIdentically(t *testing.T) {
	var carried [2][]catalog.Entry
	var rows [2][2]int
	for i, local := range []string{"onlyOnReplicaA", "onlyOnReplicaB"} {
		n := openManagedNode(t)
		seedVertices(t, n, 1, 10, 20, 60, 70)
		cat, _ := catalog.Open(n.Store(), 1)
		if _, err := cat.EnsureProp(local); err != nil { // id 1, a different name on each
			t.Fatal(err)
		}
		l1, _ := n.NewestAppliedTS(1)
		idx, _ := n.AppliedIndex(1)
		c := &rpc.SplitCommand{NewPid: 2, SplitAt: 50, StoreTs: l1 + 1000,
			Names: []*rpc.CatalogName{{Ns: 3, Id: 1, Name: "emb"}}}
		if err := n.applySplit(1, idx+1, c); err != nil {
			t.Fatal(err)
		}
		var err error
		if carried[i], err = catalog.Entries(n.Store(), 2); err != nil {
			t.Fatal(err)
		}
		rows[i] = [2]int{countVertices(t, n, 1), countVertices(t, n, 2)}
		if r, _ := n.Range(2); r.Lo != 50 {
			t.Errorf("replica %d child range = %+v", i, r)
		}
	}
	if len(carried[0]) != 1 || carried[0][0] != (catalog.Entry{NS: 3, ID: 1, Name: "emb"}) || len(carried[1]) != 1 || carried[1][0] != carried[0][0] {
		t.Errorf("carried names differ between replicas: %v vs %v, want only the command's", carried[0], carried[1])
	}
	if rows[0] != rows[1] || rows[0] != [2]int{2, 2} {
		t.Errorf("rows differ between replicas: %v vs %v", rows[0], rows[1])
	}
}

// The same for a merge: the acceptor ends with the command's names on every
// replica, whatever its own catalog said about the donor.
func TestReplicasWithDifferentCatalogsApplyAMergeIdentically(t *testing.T) {
	var got [2][]catalog.Entry
	var rows [2]int
	for i, local := range []string{"A", "B"} {
		n := openManagedNode(t)
		seedVertices(t, n, 1, 10, 20, 60, 70)
		sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := n.Split(sctx, 1, 2, 50); err != nil {
			t.Fatal(err)
		}
		cancel()
		waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
		// Local-only entries on the DONOR, different per replica: a merge
		// that read the donor's catalog at apply would carry them.
		donor, _ := catalog.Open(n.Store(), 2)
		if _, err := donor.EnsureProp("donorLocal" + local); err != nil {
			t.Fatal(err)
		}
		l1, _ := n.NewestAppliedTS(1)
		idx, _ := n.AppliedIndex(1)
		cmd := &rpc.MergeCommand{FromPid: 2, StoreTs: l1 + 1000,
			Names: []*rpc.CatalogName{{Ns: 3, Id: 7, Name: "fromTheCommand"}}}
		if err := n.applyMerge(1, idx+1, cmd); err != nil {
			t.Fatal(err)
		}
		var err error
		if got[i], err = catalog.Entries(n.Store(), 1); err != nil {
			t.Fatal(err)
		}
		rows[i] = countVertices(t, n, 1)
		if r, _ := n.Range(1); r != kv.FullRange() {
			t.Errorf("replica %d acceptor range = %+v, want the whole keyspace", i, r)
		}
	}
	for i := range got {
		var has bool
		for _, e := range got[i] {
			if e.Name == "fromTheCommand" && e.ID == 7 {
				has = true
			}
			if e.Name == "donorLocalA" || e.Name == "donorLocalB" {
				t.Errorf("replica %d carried %q, which only its local donor catalog had", i, e.Name)
			}
		}
		if !has {
			t.Errorf("replica %d lacks the command's name: %v", i, got[i])
		}
	}
	if rows[0] != rows[1] {
		t.Errorf("rows differ between replicas: %v", rows)
	}
}

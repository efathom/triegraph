package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// hasEntry reports whether entries name id as name in namespace ns.
func hasEntry(entries []catalog.Entry, ns uint8, id uint16, name string) bool {
	for _, e := range entries {
		if e.NS == ns && e.ID == id && e.Name == name {
			return true
		}
	}
	return false
}

// Review focus 3: a replica that never ran Ensure* -- a follower here --
// holds the name of every row it holds, because the names came down the
// partition's log with the rows. Before this, a name reached only the
// node that allocated it (a local SetAuto), so the follower's feature
// groups silently skipped the property.
func TestAFollowerThatNeverRanEnsureNamesEveryRow(t *testing.T) {
	c := StartWithSampling(t, 3, 1, WithManagedStore())
	const pid = uint32(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	leaderID := c.LeaderID(pid)
	leader := c.Node(leaderID)
	cat, err := catalog.Open(leader.Store(), pid)
	if err != nil {
		t.Fatal(err)
	}
	label, err := cat.EnsureLabel("Gadget")
	if err != nil {
		t.Fatal(err)
	}
	emb, err := cat.EnsureProp("gadget_emb")
	if err != nil {
		t.Fatal(err)
	}
	const vid = uint64(5)
	if err := leader.Write(ctx, pid, func(x *kv.Txn) error {
		if err := x.CreateVertex(pid, vid, []uint16{label}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(pid, vid, emb),
			exec.EncodeValue(exec.Vector32([]float32{1, 2, 3, 4})))
	}); err != nil {
		t.Fatal(err)
	}

	var follower uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leaderID {
			follower = id
			break
		}
	}
	fstore := c.Node(follower).Store()
	Eventually(t, "the follower's store to hold both names", func() bool {
		es, err := catalog.Entries(fstore, pid)
		if err != nil {
			t.Fatal(err)
		}
		return hasEntry(es, 1, label, "Gadget") && hasEntry(es, 3, emb, "gadget_emb")
	})

	fcat, err := catalog.Open(fstore, pid)
	if err != nil {
		t.Fatal(err)
	}
	if got := fcat.LabelName(label); got != "Gadget" {
		t.Errorf("follower names label %d %q, want Gadget", label, got)
	}
	if got := fcat.PropName(emb); got != "gadget_emb" {
		t.Errorf("follower names property %d %q, want gadget_emb", emb, got)
	}

	c.RefreshAllSnapshots(t)
	ref, release, err := c.Serving(follower).Refs(ctx, pid, "gadget_emb", []uint64{vid})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if ref.GetRows() != 1 || ref.GetDims() != 4 {
		t.Fatalf("follower's feature group: rows=%d dims=%d, want 1 row of 4", ref.GetRows(), ref.GetDims())
	}
}

// Ids are cluster-wide: a name means one id on every partition, whichever
// partition saw it first. Per-partition dense allocation gave the first
// new name on each partition id 1, so two different names shared it.
func TestTwoPartitionsGetTheSameIDForANewName(t *testing.T) {
	c := StartWithSampling(t, 3, 2, WithManagedStore(), WithRanges(twoPartitionRanges))
	open := func(node uint64, pid uint32) *catalog.KV {
		t.Helper()
		cat, err := catalog.Open(c.Node(node).Store(), pid)
		if err != nil {
			t.Fatal(err)
		}
		return cat
	}
	one, two := open(1, 1), open(1, 2)
	a, err := one.EnsureProp("only_on_one")
	if err != nil {
		t.Fatal(err)
	}
	b, err := two.EnsureProp("only_on_two")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatalf("two different names got id %d, one on each partition", a)
	}
	if got, err := one.EnsureProp("only_on_two"); err != nil || got != b {
		t.Errorf("partition 1 gives only_on_two id %d (%v), partition 2 gave %d", got, err, b)
	}
	// Another node, another partition: still the same id.
	if got, err := open(2, 2).EnsureProp("only_on_one"); err != nil || got != a {
		t.Errorf("node 2 partition 2 gives only_on_one id %d (%v), node 1 partition 1 gave %d", got, err, a)
	}
}

// Distributed plans every query with its base partition's catalog. A label
// and a property used only by rows on another partition are not in that
// catalog's store; the catalog must resolve them through PD, or the query
// silently returns nothing.
func TestDistributedResolvesAnIDOnlyAnotherPartitionUses(t *testing.T) {
	c := StartWithSampling(t, 3, 2, WithManagedStore(), WithRanges(twoPartitionRanges))
	const pid = uint32(2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Leader(pid)
	cat, err := catalog.Open(leader.Store(), pid)
	if err != nil {
		t.Fatal(err)
	}
	label, err := cat.EnsureLabel("Widget")
	if err != nil {
		t.Fatal(err)
	}
	colour, err := cat.EnsureProp("colour")
	if err != nil {
		t.Fatal(err)
	}
	var vid uint64 = cut + 5
	if err := leader.Write(ctx, pid, func(x *kv.Txn) error {
		if err := x.CreateVertex(pid, vid, []uint16{label}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(pid, vid, colour), exec.EncodeValue(exec.Str("red")))
	}); err != nil {
		t.Fatal(err)
	}
	c.RefreshAllSnapshots(t)

	for _, node := range []uint64{1, 2, 3} {
		// The base partition's store never saw either name.
		es, err := catalog.Entries(c.Node(node).Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if hasEntry(es, 1, label, "Widget") || hasEntry(es, 3, colour, "colour") {
			t.Fatalf("node %d: partition 1 holds the names; the test would not exercise PD", node)
		}
		rows := c.Query(t, c.PD, node, false, "MATCH (n:Widget) RETURN n.colour")
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "red" {
			t.Errorf("node %d: MATCH (n:Widget) RETURN n.colour = %v, want [[red]]", node, rows)
		}
	}
}

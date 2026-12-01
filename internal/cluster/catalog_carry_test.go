package cluster

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/catalog"
)

// A partition's rows hold its catalog's ids, so a split must hand the child
// the names with the rows. Before it did, the child could not name its own
// properties: a vector property built no feature group and its rows
// vanished without an error.
func TestSplitCarriesTheCatalogToTheChild(t *testing.T) {
	n := singleNode(t)
	cat, err := catalog.Open(n.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	emb, _ := cat.EnsureProp("emb")
	label, _ := cat.EnsureLabel("Doc")
	seedVertices(t, n, 1, 10, 20, 60, 70)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 40); err != nil {
		t.Fatal(err)
	}
	child, err := catalog.Open(n.Store(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := child.PropName(emb); got != "emb" {
		t.Errorf("the child names property %d %q, want %q", emb, got, "emb")
	}
	if got := child.LabelName(label); got != "Doc" {
		t.Errorf("the child names label %d %q, want %q", label, got, "Doc")
	}
}

// Merge is the same in reverse: the acceptor takes the donor's rows and
// must be able to read them.
func TestMergeCarriesTheDonorsCatalog(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70)
	donor, err := catalog.Open(n.Store(), 2)
	if err != nil {
		t.Fatal(err)
	}
	vec, _ := donor.EnsureProp("only-on-the-donor")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	acc, err := catalog.Open(n.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := acc.PropName(vec); got != "only-on-the-donor" {
		t.Errorf("the acceptor names the donor's property %d %q", vec, got)
	}
}

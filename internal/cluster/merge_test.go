package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// splitThen gives a node two adjacent partitions.
func splitThen(t *testing.T, vids ...uint64) *Node {
	t.Helper()
	n := singleNode(t)
	seedVertices(t, n, 1, vids...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
	return n
}

// Merge is split run backwards.
func TestMergeAbsorbsTheDonor(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	if got := countVertices(t, n, 1); got != 4 {
		t.Errorf("the acceptor holds %d vertices, want all 4", got)
	}
	r, err := n.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	if r != kv.FullRange() {
		t.Errorf("acceptor range = %+v, want the whole keyspace back", r)
	}
	for _, p := range n.Partitions() {
		if p == 2 {
			t.Error("the donor partition is still hosted")
		}
	}
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, 90, []uint16{7})
	}); err != nil {
		t.Errorf("the merged partition refused a vertex it now owns: %v", err)
	}
}

// Merging across a gap would claim vertex ids nobody holds.
func TestMergeRefusesNonAdjacentRanges(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 2", func() bool { return n.LeaderID(2) != 0 })
	if err := n.Split(ctx, 2, 3, 100); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 3", func() bool { return n.LeaderID(3) != 0 })

	// 1 is [0,50), 3 is [100,inf) — not adjacent.
	if err := n.Merge(ctx, 1, 3); !errors.Is(err, ErrNotAdjacent) {
		t.Errorf("merging across a gap = %v, want ErrNotAdjacent", err)
	}
}

func TestMergeValidatesItsArguments(t *testing.T) {
	n := splitThen(t, 10, 60)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := n.Merge(ctx, 1, 1); err == nil {
		t.Error("a partition was merged into itself")
	}
	if err := n.Merge(ctx, 1, 99); err == nil {
		t.Error("an unhosted donor was accepted")
	}
}

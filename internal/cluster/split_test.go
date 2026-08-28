package cluster

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

func seedVertices(t *testing.T, n *Node, pid uint32, vids ...uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, v := range vids {
		if err := n.Write(ctx, pid, func(x *kv.Txn) error {
			if err := x.CreateVertex(pid, v, []uint16{7}); err != nil {
				return err
			}
			return x.SetEdgeLocal(pid, v, 3, v+1, 0, nil)
		}); err != nil {
			t.Fatalf("seed %d: %v", v, err)
		}
	}
}

func countVertices(t *testing.T, n *Node, pid uint32) int {
	t.Helper()
	seen := map[uint64]bool{}
	if err := n.Read(pid, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexStub), func(k, _ []byte) error {
			if vid, ok := kv.OwnerVID(k); ok {
				seen[vid] = true
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return len(seen)
}

// Rows above the cut move, rows below stay, and both partitions are live.
func TestSplitMovesTheUpperRange(t *testing.T) {
	n := singleNode(t)
	seedVertices(t, n, 1, 10, 20, 30, 40, 50, 60)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 40); err != nil {
		t.Fatal(err)
	}

	if got := countVertices(t, n, 1); got != 3 {
		t.Errorf("old partition holds %d vertices, want 3 (10, 20, 30)", got)
	}
	waitFor(t, "the new partition to be live", func() bool {
		for _, p := range n.Partitions() {
			if p == 2 {
				return true
			}
		}
		return false
	})
	if got := countVertices(t, n, 2); got != 3 {
		t.Errorf("new partition holds %d vertices, want 3 (40, 50, 60)", got)
	}
}

// Ranges must tile: the old narrows, the new takes the rest.
func TestSplitNarrowsAndAssignsRanges(t *testing.T) {
	n := singleNode(t)
	seedVertices(t, n, 1, 10, 90)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	oldR, err := n.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	if oldR != (kv.VIDRange{Lo: 0, Hi: 50}) {
		t.Errorf("old range = %+v, want [0,50)", oldR)
	}
	waitFor(t, "the new partition's range", func() bool {
		r, err := n.Range(2)
		return err == nil && r == kv.VIDRange{Lo: 50, Hi: ^uint64(0)}
	})
}

// The split and the range guard working together.
func TestAfterSplitEachPartitionOwnsItsHalf(t *testing.T) {
	n := singleNode(t)
	seedVertices(t, n, 1, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })

	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, 60, []uint16{7})
	}); err == nil {
		t.Error("the old partition accepted a vertex above the cut")
	}
	if err := n.Write(ctx, 2, func(x *kv.Txn) error {
		return x.CreateVertex(2, 60, []uint16{7})
	}); err != nil {
		t.Errorf("the new partition refused a vertex it owns: %v", err)
	}
}

func TestSplitValidatesTheCut(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, c := range []struct {
		name   string
		newPID uint32
		at     uint64
	}{
		{"partition id 0", 0, 50},
		{"splitting into itself", 1, 50},
		{"cut at the range's low bound moves everything", 2, 0},
		{"cut at the range's high bound moves nothing", 2, ^uint64(0)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := n.Split(ctx, 1, c.newPID, c.at); err == nil {
				t.Error("an invalid split was accepted")
			}
		})
	}
}

package cluster

import (
	"testing"

	"triegraph/internal/kv"
)

// allocates checks that the next ids pid hands out are none of the vertices
// there are: an id given twice is one vertex overwriting another.
func allocatesFresh(t *testing.T, n *Node, pid uint32, count int, taken ...uint64) {
	t.Helper()
	ctx := directCtx(t)
	seen := map[uint64]bool{}
	for _, v := range taken {
		seen[v] = true
	}
	for range count {
		id, err := n.NextVertexID(ctx, pid)
		if err != nil {
			t.Fatalf("partition %d: NextVertexID: %v", pid, err)
		}
		if seen[id] {
			t.Errorf("partition %d handed out id %d, which is taken", pid, id)
		}
		seen[id] = true
	}
}

// A split's child is born holding vertices. Its first allocations must not
// name them.
func TestASplitChildDoesNotReissueIds(t *testing.T) {
	n := openManagedNode(t)
	ctx := directCtx(t)
	for range 10 {
		if _, err := n.NextVertexID(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	seedVertices(t, n, 1, 0, 1, 5, 6, 9)
	if err := n.Split(ctx, 1, 2, 5); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the child to lead", func() bool { return n.LeaderID(2) != 0 })
	f := counterFrom(max(rawNewestTS(t, n, 1), rawNewestTS(t, n, 2)))
	n.tsFn.Store(&f)
	allocatesFresh(t, n, 2, 10, 5, 6, 7, 8, 9)
}

// A merge moves the acceptor's range over vertices it never issued.
func TestAMergeDoesNotReissueIds(t *testing.T) {
	n := twoManagedPartitions(t, 10, 60)
	ctx := directCtx(t)
	var taken []uint64
	for _, pid := range []uint32{1, 2} {
		for range 5 {
			id, err := n.NextVertexID(ctx, pid)
			if err != nil {
				t.Fatal(err)
			}
			taken = append(taken, id)
			if err := n.Write(ctx, pid, func(x *kv.Txn) error { return x.Set(kv.VertexStubKey(pid, id), nil) }); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	allocatesFresh(t, n, 1, 200, taken...)
}

// Where a split's child counts from is replicated state, so it must come
// out the same on every replica -- and a deleted vertex's rows need not be
// the same: each replica's compaction drops a tombstone, and the versions
// under it, in its own time.
func TestADeletedVertexDoesNotDecideTheIdBase(t *testing.T) {
	base := func(compacted bool) uint64 {
		s, err := kv.Open(kv.Options{InMemory: true, Managed: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		put := func(ts, vid uint64, del bool) {
			if err := s.ApplyOpsAt(ts, []kv.Op{{Key: kv.VertexStubKey(1, vid), Delete: del}}); err != nil {
				t.Fatal(err)
			}
		}
		put(5, 30, false)
		if !compacted {
			put(6, 50, false)
			put(10, 50, true)
		}
		// Deleted and made again: there.
		put(6, 40, false)
		put(7, 40, true)
		put(8, 40, false)
		ops, err := s.ExtractRange(1, 20, 100, 2)
		if err != nil {
			t.Fatal(err)
		}
		return pastVertices(25, ops)
	}
	if whole, compacted := base(false), base(true); whole != 41 || compacted != 41 {
		t.Errorf("the child counts from %d on a replica that still holds a deleted vertex's rows "+
			"and %d on one that has compacted them; want 41 on both", whole, compacted)
	}
}

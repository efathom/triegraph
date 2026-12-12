package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// A partition with no recorded range holds everything — the state every
// cluster starts in.
func TestUnsplitPartitionHoldsTheWholeKeyspace(t *testing.T) {
	n := singleNode(t)
	r, err := n.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	if r != kv.FullRange() {
		t.Errorf("range = %+v, want the full keyspace", r)
	}
}

// Once the range narrows, a write to a vertex outside it must be REFUSED.
func TestWriteOutsideTheRangeIsRefused(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := n.SetRange(ctx, 1, kv.VIDRange{Lo: 0, Hi: 100}); err != nil {
		t.Fatal(err)
	}
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, 50, []uint16{7})
	}); err != nil {
		t.Fatalf("a write inside the range was refused: %v", err)
	}
	err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, 500, []uint16{7})
	})
	if !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("a write to vertex 500 in range [0,100) = %v, want ErrOutOfRange", err)
	}
}

// A refused write must leave nothing behind.
func TestRefusedWriteCommitsNothing(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.SetRange(ctx, 1, kv.VIDRange{Lo: 0, Hi: 100}); err != nil {
		t.Fatal(err)
	}
	_ = n.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, 20, []uint16{7}); err != nil {
			return err
		}
		return x.CreateVertex(1, 900, []uint16{7})
	})
	if err := n.Read(1, func(x *kv.Txn) error {
		ok, err := x.VertexExists(1, 20)
		if err != nil {
			return err
		}
		if ok {
			t.Error("the in-range half of a refused batch was committed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Per-partition rows have no owning vertex and must never be range-checked.
func TestPartitionRowsAreNotRangeChecked(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.SetRange(ctx, 1, kv.VIDRange{Lo: 0, Hi: 10}); err != nil {
		t.Fatal(err)
	}
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		_, err := x.NextVertexID(1)
		return err
	}); err != nil {
		t.Errorf("a write touching only per-partition rows was refused: %v", err)
	}
}

// The range is data, not memory.
func TestRangeSurvivesRestart(t *testing.T) {
	dir, raftDir := t.TempDir(), t.TempDir()
	mk := func() Config {
		return Config{
			NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
			RaftDir: raftDir, DataDir: dir, TickMS: 20,
			Partitions:   map[uint32]Partition{1: {Voters: []uint64{1}}},
			ManagedStore: StoreMode(false), // as written; one partition defaults to managed
		}
	}
	n, err := Open(mk())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	want := kv.VIDRange{Lo: 0, Hi: 777}
	if err := n.SetRange(ctx, 1, want); err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = n.Close()

	n2, err := Open(mk())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n2.Close() })
	got, err := n2.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("range after restart = %+v, want %+v", got, want)
	}
}

// A vertex id is allocated only inside the partition's RECORDED range. A
// partition that has not adopted its range from PD yet "holds everything",
// and allocating from that hands out ids from the bottom of the keyspace
// that belong to another partition -- which then allocates the same ids
// itself. The M5-1 driver gate found exactly that: a Cypher CREATE in the
// first seconds of a cluster gave a vertex the id of another partition's
// vertex, and a later DETACH DELETE of the one took the other with it.
//
// A node of a ONE-partition cluster is exempt: that partition owns the
// whole keyspace until a split, which records both halves.
func TestNoVertexIDBeforeTheRangeIsRecorded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := singleNode(t).NextVertexID(ctx, 1); err != nil {
		t.Fatalf("a one-partition cluster's id with no range record: %v", err)
	}

	n := newNode(t, func(c *Config) {
		c.Partitions[2] = Partition{Voters: []uint64{1}}
	})
	if _, err := n.NextVertexID(ctx, 1); !errors.Is(err, ErrNoRange) {
		t.Fatalf("an id before the range is recorded = %v, want ErrNoRange", err)
	}
	r := kv.VIDRange{Lo: 1000, Hi: 2000}
	if err := n.SetRange(ctx, 1, r); err != nil {
		t.Fatal(err)
	}
	vid, err := n.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Contains(vid) {
		t.Errorf("allocated vid %d outside the recorded range [%d,%d)", vid, r.Lo, r.Hi)
	}
}

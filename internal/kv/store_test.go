package kv

import (
	"bytes"
	"testing"
)

// A retried batch must leave the store byte-identical, statistics included.
//
// cluster.Node.Write replicates effects through Raft, and a client whose
// ProposeWait times out cannot know whether the entry committed — so it
// retries, and the batch applies twice. The adjacency rows survive that
// (Set is idempotent); the edge-type counter did not, and plan.NewKVStats
// reads that counter to choose anchors and expansion directions.
func TestSetEdgeOutIsIdempotent(t *testing.T) {
	s := openTestStore(t)

	for i := 0; i < 3; i++ {
		if err := s.Update(func(x *Txn) error {
			return x.SetEdgeOut(1, 10, 7, 20, 0, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}

	var n uint64
	if err := s.ViewAt(0, func(x *Txn) error {
		var e error
		n, e = x.EdgeTypeCount(1, 7)
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("edge-type counter = %d after writing one edge three times, want 1", n)
	}
}

// Distinct edges still count separately — the check must be per key, not a
// blanket "already seen this type".
func TestSetEdgeOutCountsDistinctEdges(t *testing.T) {
	s := openTestStore(t)
	if err := s.Update(func(x *Txn) error {
		for dst := uint64(20); dst < 25; dst++ {
			if err := x.SetEdgeOut(1, 10, 7, dst, 0, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var n uint64
	if err := s.ViewAt(0, func(x *Txn) error {
		var e error
		n, e = x.EdgeTypeCount(1, 7)
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Errorf("edge-type counter = %d after five distinct edges, want 5", n)
	}
}

// Parallel edges are distinct keys — seq is part of the key — so they count
// separately. Collapsing them here would undercount a multigraph.
func TestSetEdgeOutCountsParallelEdges(t *testing.T) {
	s := openTestStore(t)
	if err := s.Update(func(x *Txn) error {
		for seq := uint64(0); seq < 3; seq++ {
			if err := x.SetEdgeOut(1, 10, 7, 20, seq, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var n uint64
	if err := s.ViewAt(0, func(x *Txn) error {
		var e error
		n, e = x.EdgeTypeCount(1, 7)
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Errorf("edge-type counter = %d for three parallel edges, want 3", n)
	}
}

// Re-writing an edge with new properties updates the row without counting
// it again. An ingest that corrects a property must not inflate statistics.
func TestSetEdgeOutUpdatesPropertiesWithoutRecounting(t *testing.T) {
	s := openTestStore(t)
	if err := s.Update(func(x *Txn) error {
		if err := x.SetEdgeOut(1, 10, 7, 20, 0, []byte("first")); err != nil {
			return err
		}
		return x.SetEdgeOut(1, 10, 7, 20, 0, []byte("second"))
	}); err != nil {
		t.Fatal(err)
	}
	var (
		n   uint64
		got []byte
	)
	if err := s.ViewAt(0, func(x *Txn) error {
		v, err := x.Get(AdjOutKey(1, 10, 7, 20, 0))
		if err != nil {
			return err
		}
		got = append([]byte(nil), v...)
		n, err = x.EdgeTypeCount(1, 7)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if string(got) != "second" {
		t.Errorf("edge properties = %q, want the second write", got)
	}
	if n != 1 {
		t.Errorf("edge-type counter = %d after a property update, want 1", n)
	}
}

// Touched and Ops must hand out copies: callers retain them past commit,
// and aliasing the Txn's slices would let a later write rewrite what the
// caller thought was settled (stale Tier-1 invalidation, corrupt Raft
// batches).
func TestTouchedAndOpsReturnCopies(t *testing.T) {
	s := openTestStore(t)
	if err := s.Update(func(x *Txn) error {
		x.Record()
		if err := x.SetEdgeLocal(1, 10, 7, 20, 0, []byte("v")); err != nil {
			return err
		}
		first := x.Touched()
		first[0] = 999
		if got := x.Touched(); len(got) != 2 || got[0] != 10 || got[1] != 20 {
			t.Errorf("Touched after mutating the snapshot = %v, want [10 20] — the caller aliases Txn memory", got)
		}
		ops := x.Ops()
		ops[0].Key[0] ^= 0xFF
		ops[0].Val[0] ^= 0xFF
		again := x.Ops()
		if !bytes.Equal(again[0].Key, AdjOutKey(1, 10, 7, 20, 0)) {
			t.Errorf("Ops key changed after mutating the snapshot — the caller aliases Txn memory")
		}
		if string(again[0].Val) != "v" {
			t.Errorf("Ops val = %q after mutating the snapshot, want %q", again[0].Val, "v")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// An in-memory store has no value log, so a value above ValueThreshold
// has nowhere to go and Badger refuses it. That must not make in-memory
// and on-disk stores behave differently: a 2 KiB LDBC Post body stores
// fine on disk, and most of this repository's tests run in memory.
func TestInMemoryStoreAcceptsAValueLargerThanTheOnDiskThreshold(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	key := VertexPropKey(1, 42, 7)
	want := bytes.Repeat([]byte("x"), 4<<10)
	if err := s.Update(func(x *Txn) error { return x.Set(key, want) }); err != nil {
		t.Fatalf("storing a %d-byte value: %v", len(want), err)
	}
	var got []byte
	if err := s.ViewAt(0, func(x *Txn) error {
		v, err := x.Get(key)
		got = append([]byte(nil), v...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("read back %d bytes, wrote %d", len(got), len(want))
	}
}

func TestStoreSyncSucceeds(t *testing.T) {
	s := openTestStore(t)
	if err := s.Update(func(x *Txn) error { return x.Set(VertexPropKey(1, 1, 1), []byte("v")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Errorf("Sync = %v", err)
	}
}

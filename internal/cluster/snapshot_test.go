package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/raftx"
)

// dumpPartition returns every key/value under a partition, for comparing two
// nodes byte for byte.
func dumpPartition(t *testing.T, n *Node, pid uint32) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	if err := n.Read(pid, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionPrefix(pid), func(k, v []byte) error {
			out[string(k)] = append([]byte(nil), v...)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// An empty partition has nothing to snapshot. That must be "nothing to
// do", not an error: the error path stops the partition's group, wedging a
// healthy empty partition forever.
func TestGenerateSnapshotOfEmptyPartitionNeedsNothing(t *testing.T) {
	n := singleNode(t)
	idx, data, err := n.GenerateSnapshot(1)
	if err != nil {
		t.Fatalf("GenerateSnapshot of an empty partition = %v, want no error", err)
	}
	if idx != 0 {
		t.Errorf("GenerateSnapshot index = %d, want 0 for nothing applied", idx)
	}
	if len(data) != 0 {
		t.Errorf("GenerateSnapshot returned %d bytes, want none", len(data))
	}
}

// A snapshot must round-trip: what it captures is what a fresh store holds
// after installing it, byte for byte.
func TestSnapshotRoundTripsThePartition(t *testing.T) {
	src := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 20; i++ {
		if err := src.Write(ctx, 1, func(x *kv.Txn) error {
			vid, err := x.NextVertexID(1)
			if err != nil {
				return err
			}
			return x.CreateVertex(1, vid, []uint16{7})
		}); err != nil {
			t.Fatal(err)
		}
	}
	want := dumpPartition(t, src, 1)

	idx, data, err := src.GenerateSnapshot(1)
	if err != nil {
		t.Fatal(err)
	}
	if idx == 0 || len(data) == 0 {
		t.Fatalf("GenerateSnapshot returned index %d, %d bytes", idx, len(data))
	}

	dst := singleNode(t)
	if err := dst.InstallSnapshot(1, idx, data); err != nil {
		t.Fatal(err)
	}
	got := dumpPartition(t, dst, 1)

	if len(got) != len(want) {
		t.Fatalf("installed partition holds %d keys, source held %d", len(got), len(want))
	}
	for k, wv := range want {
		if !bytes.Equal(got[k], wv) {
			t.Errorf("key %x differs after snapshot install", k)
		}
	}
	if dst.appliedIndex(1) != idx {
		t.Errorf("applied index after install = %d, want %d", dst.appliedIndex(1), idx)
	}
}

// Install must REPLACE, not merge. A key the destination has and the
// snapshot does not is state from a history this node is abandoning.
func TestInstallSnapshotReplacesRatherThanMerges(t *testing.T) {
	src := singleNode(t)
	dst := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := src.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(append(kv.PartitionPrefix(1), 'a'), []byte("from-source"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := dst.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(append(kv.PartitionPrefix(1), 'b'), []byte("stale"))
	}); err != nil {
		t.Fatal(err)
	}

	idx, data, err := src.GenerateSnapshot(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := dst.InstallSnapshot(1, idx, data); err != nil {
		t.Fatal(err)
	}
	if err := dst.Read(1, func(x *kv.Txn) error {
		if _, err := x.Get(append(kv.PartitionPrefix(1), 'b')); err == nil {
			t.Error("a key absent from the snapshot survived the install")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The group must produce a snapshot on its own once enough has been applied,
// and must compact the log to it — otherwise Storage.Snapshot() stays empty
// and a lagging follower can never be caught up.
func TestGroupSnapshotsAndCompactsAutomatically(t *testing.T) {
	n := newNode(t, func(c *Config) { c.SnapshotEntries = 8 })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for i := 0; i < 40; i++ {
		// A real key builder, not a fabricated `pid | byte(i)`: that form is
		// HdrLen bytes and collides with the per-partition singleton tags —
		// at i == 0x0B it IS the partition-range key.
		if err := n.Write(ctx, 1, func(x *kv.Txn) error {
			return x.Set(kv.VertexPropKey(1, uint64(i), 1), []byte("v"))
		}); err != nil {
			t.Fatal(err)
		}
	}

	st, err := n.raft.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the log to be compacted", func() bool {
		first, _ := st.FirstIndex()
		return first > 1
	})
	snap, err := st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.GetMetadata().GetIndex() == 0 {
		t.Fatal("no snapshot was ever created, so a lagging follower cannot be caught up")
	}
	if len(snap.GetData()) == 0 {
		t.Error("the snapshot carries no state-machine payload")
	}
}

// A dump over the limit stops with ErrSnapshotTooLarge; one at it is whole.
func TestGenerateSnapshotStopsAtTheLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	limit := 0
	n := newNode(t, func(c *Config) { c.MaxSnapshotBytes = limit })
	for i := 0; i < 200; i++ {
		key := kv.DataKey(1, fmt.Appendf(nil, "row-%d", i), 1)
		if err := n.Write(ctx, 1, func(x *kv.Txn) error { return x.Set(key, []byte("value")) }); err != nil {
			t.Fatal(err)
		}
	}
	_, data, err := n.GenerateSnapshot(1)
	if err != nil {
		t.Fatal(err)
	}
	size := len(data)
	n.cfg.MaxSnapshotBytes = size
	if _, data, err := n.GenerateSnapshot(1); err != nil || len(data) != size {
		t.Errorf("a %d-byte dump at a %d-byte limit gave %d bytes, %v", size, size, len(data), err)
	}
	n.cfg.MaxSnapshotBytes = size - 1
	if _, data, err := n.GenerateSnapshot(1); !errors.Is(err, raftx.ErrSnapshotTooLarge) || data != nil {
		t.Errorf("a %d-byte dump over a %d-byte limit gave %d bytes, %v", size, size-1, len(data), err)
	}
}

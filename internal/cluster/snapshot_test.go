package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/snapfile"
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

// dumpVersions returns every version of every key under a partition,
// tombstones included, newest first per key. The applied state is left
// out: an install writes it afresh, at a version of its own, so its history
// is the one row a copy does not carry over; dumpPartition compares its
// current value.
func dumpVersions(t *testing.T, n *Node, pid uint32) []string {
	t.Helper()
	applied := kv.AppliedIndexKey(pid)
	var out []string
	if err := n.data.ScanVersions(kv.PartitionPrefix(pid), func(op kv.Op) error {
		if !bytes.Equal(op.Key, applied) {
			out = append(out, fmt.Sprintf("%x@%d del=%v %x", op.Key, op.Version, op.Delete, op.Val))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// sameState fails the test unless two nodes hold partition pid alike: every
// current value, the applied state included, and every version.
func sameState(t *testing.T, got, want *Node, pid uint32) {
	t.Helper()
	g, w := dumpPartition(t, got, pid), dumpPartition(t, want, pid)
	if len(g) != len(w) {
		t.Errorf("partition %d holds %d keys, want %d", pid, len(g), len(w))
	}
	for k, wv := range w {
		if gv, ok := g[k]; !ok || !bytes.Equal(gv, wv) {
			t.Errorf("key %x = %x (present %v), want %x", k, gv, ok, wv)
		}
	}
	for k := range g {
		if _, ok := w[k]; !ok {
			t.Errorf("key %x is extra", k)
		}
	}
	if gv, wv := dumpVersions(t, got, pid), dumpVersions(t, want, pid); !slices.Equal(gv, wv) {
		t.Errorf("partition %d versions differ:\n got %d: %v\nwant %d: %v", pid, len(gv), gv, len(wv), wv)
	}
}

// buildCopy writes a copy of pid on n labelled index, as raftx's build
// does: opened, then written. index 0 means the partition's applied index.
func buildCopy(t *testing.T, n *Node, pid uint32, index uint64) (uint64, []byte) {
	t.Helper()
	if index == 0 {
		index = n.appliedIndex(pid)
	}
	b, err := n.OpenSnapshot(pid, index, 1, &raftpb.ConfState{Voters: []uint64{1}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	desc, err := b.Write(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !snapfile.IsDescriptor(desc) {
		t.Fatalf("Write returned %d bytes that are not a descriptor", len(desc))
	}
	return index, desc
}

// stageCopy carries a copy from src's directory into dst's, chunk by
// chunk, as the transfer stream does.
func stageCopy(t *testing.T, src *snapfile.Dir, dst *snapfile.Dir, desc []byte) {
	t.Helper()
	d, err := snapfile.ParseDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	f, release, err := src.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	st, err := dst.Stage(d)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	buf := make([]byte, 64<<10)
	var off int64
	for {
		k, err := f.ReadAt(buf, off)
		if k > 0 {
			if err := st.WriteAt(off, buf[:k], snapfile.ChunkCRC(buf[:k])); err != nil {
				t.Fatal(err)
			}
			off += int64(k)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
}

// copyInto builds a copy of pid on src at its applied index and stages it
// on dst, returning the index and descriptor to install.
func copyInto(t *testing.T, src, dst *Node, pid uint32) (uint64, []byte) {
	t.Helper()
	idx, desc := buildCopy(t, src, pid, 0)
	stageCopy(t, src.snaps, dst.snaps, desc)
	return idx, desc
}

func staged(t *testing.T, n *Node, desc []byte) bool {
	t.Helper()
	d, err := snapfile.ParseDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	_, ok := n.snaps.Staged(d)
	return ok
}

// writeHistory gives partition 1 rows with a history: values written,
// overwritten and deleted, so a managed store holds several versions and
// tombstones.
func writeHistory(t *testing.T, n *Node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ {
		key := kv.DataKey(1, fmt.Appendf(nil, "row-%d", i%8), 1)
		val := fmt.Appendf(nil, "v%d", i)
		if err := n.Write(ctx, 1, func(x *kv.Txn) error {
			if i%5 == 4 {
				return x.Delete(key)
			}
			return x.Set(key, val)
		}); err != nil {
			t.Fatal(err)
		}
	}
	seedVertices(t, n, 1, 10, 11, 12)
}

// A copy must round-trip: what it captures is what a fresh store holds
// after installing it, every version and tombstone included, in either
// store mode.
func TestACopyRoundTripsThePartition(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(modeName(managed), func(t *testing.T) {
			mode := func(c *Config) { c.ManagedStore = StoreMode(managed) }
			src, dst := newNode(t, mode), newNode(t, mode)
			writeHistory(t, src)
			if managed {
				var tombstones int
				_ = src.data.ScanVersions(kv.PartitionPrefix(1), func(op kv.Op) error {
					if op.Delete {
						tombstones++
					}
					return nil
				})
				if tombstones == 0 {
					t.Fatal("the source holds no tombstones to carry")
				}
			}

			idx, desc := copyInto(t, src, dst, 1)
			if err := dst.CheckSnapshot(1, desc); err != nil {
				t.Fatalf("CheckSnapshot = %v", err)
			}
			if err := dst.InstallSnapshot(1, idx, desc); err != nil {
				t.Fatal(err)
			}
			sameState(t, dst, src, 1)
			if got := dst.appliedIndex(1); got != idx {
				t.Errorf("applied index after install = %d, want %d", got, idx)
			}
			if staged(t, dst, desc) {
				t.Error("the staging file outlived the install")
			}
		})
	}
}

func modeName(managed bool) string {
	if managed {
		return "managed"
	}
	return "unmanaged"
}

// A copy of a partition that has applied nothing with rows -- only raft's
// own entries -- installs as an empty partition at its index, and is no
// error on either side: an error here stops the group of a healthy empty
// partition.
func TestACopyOfAnEmptyPartitionInstalls(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(modeName(managed), func(t *testing.T) {
			mode := func(c *Config) { c.ManagedStore = StoreMode(managed) }
			src, dst := newNode(t, mode), newNode(t, mode)
			if managed {
				// A managed partition is copied once it has an L, which an
				// idle one gets from its first close.
				if err := src.proposeClose(directCtx(t), 1, 0); err != nil {
					t.Fatal(err)
				}
			}
			idx, desc := buildCopy(t, src, 1, 0)
			stageCopy(t, src.snaps, dst.snaps, desc)
			if err := dst.InstallSnapshot(1, idx, desc); err != nil {
				t.Fatal(err)
			}
			if got := dst.appliedIndex(1); got != idx {
				t.Errorf("applied index after install = %d, want %d", got, idx)
			}
		})
	}
}

// Install must REPLACE, not merge. A key the destination has and the copy
// does not is state from a history this node is abandoning.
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

	idx, desc := copyInto(t, src, dst, 1)
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	if err := dst.Read(1, func(x *kv.Txn) error {
		if _, err := x.Get(append(kv.PartitionPrefix(1), 'b')); err == nil {
			t.Error("a key absent from the copy survived the install")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A copy from a replica in the other store mode is refused by both the
// precheck and the install, and the refusal comes before the prefix is
// dropped: the target keeps every row it had.
func TestAWrongModeCopyIsRefusedBeforeAnythingIsDropped(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run("from "+modeName(managed), func(t *testing.T) {
			src := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(managed) })
			dst := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(!managed) })
			writeHistory(t, src)
			seedVertices(t, dst, 1, 50, 51)
			before := dumpPartition(t, dst, 1)

			idx, desc := copyInto(t, src, dst, 1)
			if err := dst.CheckSnapshot(1, desc); !errors.Is(err, ErrModeMismatch) {
				t.Errorf("CheckSnapshot = %v, want ErrModeMismatch", err)
			}
			if err := dst.InstallSnapshot(1, idx, desc); !errors.Is(err, ErrModeMismatch) {
				t.Errorf("InstallSnapshot = %v, want ErrModeMismatch", err)
			}
			if after := dumpPartition(t, dst, 1); !maps.EqualFunc(after, before, bytes.Equal) {
				t.Errorf("the refused copy changed the target: %d keys, had %d", len(after), len(before))
			}
		})
	}
}

// A copy for another partition is refused, before anything is dropped.
func TestACopyForAnotherPartitionIsRefused(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	writeHistory(t, src)
	seedVertices(t, dst, 1, 50)
	before := dumpPartition(t, dst, 1)
	idx, desc := copyInto(t, src, dst, 1)
	if err := dst.CheckSnapshot(2, desc); err == nil {
		t.Error("CheckSnapshot accepted partition 1's copy for partition 2")
	}
	if err := dst.InstallSnapshot(2, idx, desc); err == nil {
		t.Error("InstallSnapshot installed partition 1's copy into partition 2")
	}
	if after := dumpPartition(t, dst, 1); !maps.EqualFunc(after, before, bytes.Equal) {
		t.Error("the refused copy changed partition 1")
	}
}

// A descriptor whose file is not staged here is refused by the precheck:
// raftx persists only a snapshot the state machine can install.
func TestACopyThatIsNotStagedIsRefused(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	writeHistory(t, src)
	_, desc := buildCopy(t, src, 1, 0)
	if err := dst.CheckSnapshot(1, desc); err == nil {
		t.Error("CheckSnapshot accepted a copy with no staged file")
	}
}

// killBatches makes the install's nth batch write fail, as a kill part way
// through one does; the returned func undoes it.
func killBatches(t *testing.T, nth int) (revive func()) {
	t.Helper()
	saved := installRows
	revive = func() { installRows = saved }
	t.Cleanup(revive)
	calls := 0
	installRows = func(s *kv.Store, ops []kv.Op) error {
		calls++
		if calls == nth {
			return errKilled
		}
		return saved(s, ops)
	}
	return revive
}

// smallBatches shrinks copy batches so a few rows make several.
func smallBatches(t *testing.T, size int) {
	t.Helper()
	old := snapfile.BatchBytes
	snapfile.BatchBytes = size
	t.Cleanup(func() { snapfile.BatchBytes = old })
}

// An install killed part way is redone at the next start from the staging
// file, which is kept until the install has finished and is gone after.
func TestATornInstallIsRedoneFromTheStagingFile(t *testing.T) {
	smallBatches(t, 1<<10)
	src := openManagedNode(t)
	writeHistory(t, src)
	for vid := uint64(100); vid < 140; vid += 10 {
		seedVertices(t, src, 1, vid, vid+1, vid+2, vid+3, vid+4, vid+5, vid+6, vid+7, vid+8, vid+9)
	}
	idx, desc := buildCopy(t, src, 1, 0)
	if d, _ := snapfile.ParseDescriptor(desc); d.Size < 3*uint64(snapfile.BatchBytes) {
		t.Fatalf("the copy is %d bytes, too few for three batches of %d", d.Size, snapfile.BatchBytes)
	}

	cfg := Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		RaftDir: t.TempDir(), DataDir: t.TempDir(), TickMS: 5, ManagedStore: StoreMode(true),
		Partitions: map[uint32]Partition{1: {Voters: []uint64{1}}},
	}
	if err := kv.MarkMode(cfg.DataDir, true); err != nil {
		t.Fatal(err)
	}
	dst, err := snapfile.OpenDir(filepath.Join(cfg.DataDir, "snapshots"))
	if err != nil {
		t.Fatal(err)
	}
	stageCopy(t, src.snaps, dst, desc)
	persistSnapshot(t, cfg.RaftDir, 1, idx, desc)

	revive := killBatches(t, 3)
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := n.appliedIndex(1); got != 0 {
		t.Errorf("a torn install reads as applied through %d", got)
	}
	if !staged(t, n, desc) {
		t.Fatal("the torn install lost its staging file")
	}
	_ = n.Close()
	revive()

	n, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if got := n.appliedIndex(1); got != idx {
		t.Errorf("applied index after the next start = %d, want %d", got, idx)
	}
	sameState(t, n, src, 1)
	if staged(t, n, desc) {
		t.Error("the staging file outlived the finished install")
	}
}

// A partition over the old 32 MiB limit is copied and installed, in
// batches: no one write holds the whole of it.
func TestACopyLargerThanTheOldLimitInstallsInBatches(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 48 MiB")
	}
	src, dst := singleNode(t), singleNode(t)
	seedVertices(t, src, 1, 1) // an applied state to carry
	val := bytes.Repeat([]byte{0xAB}, 4<<10)
	const rows = 48 << 20 / (4 << 10)
	for i := 0; i < rows; i += 512 {
		ops := make([]kv.Op, 0, 512)
		for j := i; j < i+512 && j < rows; j++ {
			ops = append(ops, kv.Op{Key: kv.DataKey(1, fmt.Appendf(nil, "big-%06d", j), 1), Val: val})
		}
		if err := src.data.ApplyOps(ops); err != nil {
			t.Fatal(err)
		}
	}

	idx, desc := copyInto(t, src, dst, 1)
	saved := installRows
	t.Cleanup(func() { installRows = saved })
	writes := 0
	installRows = func(s *kv.Store, ops []kv.Op) error {
		writes++
		return saved(s, ops)
	}
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	if writes <= 12 {
		t.Errorf("48 MiB installed in %d writes, want more than 12", writes)
	}
	got, want := dumpPartition(t, dst, 1), dumpPartition(t, src, 1)
	if len(got) != len(want) || len(got) < rows {
		t.Fatalf("installed %d keys, source holds %d (at least %d)", len(got), len(want), rows)
	}
	for k, v := range want {
		if !bytes.Equal(got[k], v) {
			t.Fatalf("key %x differs after the install", k)
		}
	}
}

// legacyDump is a whole partition in today's raftdb record format: one
// WriteBatch of every version, as GenerateSnapshot wrote before copies
// were files.
func legacyDump(t *testing.T, n *Node, pid uint32) (uint64, []byte) {
	t.Helper()
	var ops []kv.Op
	if err := n.data.ScanVersions(kv.PartitionPrefix(pid), func(op kv.Op) error {
		ops = append(ops, op)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	data, err := encodeSnapshotBatch(pid, ops)
	if err != nil {
		t.Fatal(err)
	}
	return n.appliedIndex(pid), data
}

// A data directory whose raftdb holds a snapshot in the old format, a whole
// dump, with the data store behind it, starts: the dump is installed once
// and the record is rewritten as metadata only.
func TestALegacyRecordUpgradesInPlace(t *testing.T) {
	src := openManagedNode(t)
	writeHistory(t, src)
	idx, data := legacyDump(t, src, 1)
	if idx == 0 || len(data) == 0 {
		t.Fatalf("legacy dump at %d, %d bytes", idx, len(data))
	}

	raftDir, dataDir := t.TempDir(), t.TempDir()
	persistSnapshot(t, raftDir, 1, idx, data)
	n := openManagedNodeAt(t, raftDir, dataDir)
	if got := n.appliedIndex(1); got < idx {
		t.Errorf("applied index after the upgrade = %d, want at least %d", got, idx)
	}
	want := dumpPartition(t, src, 1)
	got := dumpPartition(t, n, 1)
	for k, v := range want {
		if k == string(kv.AppliedIndexKey(1)) {
			continue
		}
		if !bytes.Equal(got[k], v) {
			t.Errorf("key %x is missing or different after the upgrade", k)
		}
	}
	st, err := n.raft.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.GetMetadata().GetIndex() != idx || len(snap.GetData()) != 0 {
		t.Errorf("raftdb record after the upgrade: index %d, %d bytes; want %d, none",
			snap.GetMetadata().GetIndex(), len(snap.GetData()), idx)
	}
}

// A build abandoned before its Write, or whose Write is cancelled, writes
// nothing and leaves no file behind: raftx does not call Abort after a
// failed Write, so Write cleans up after itself.
func TestAnAbandonedCopyLeavesNoFile(t *testing.T) {
	n := singleNode(t)
	writeHistory(t, n)
	files := func() []string {
		t.Helper()
		m, err := filepath.Glob(filepath.Join(n.snapDir, "*"))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	b, err := n.OpenSnapshot(1, n.appliedIndex(1), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	b.Abort()
	if desc, err := b.Write(context.Background()); err == nil {
		t.Errorf("Write after Abort returned %d bytes and no error", len(desc))
	}

	b, err = n.OpenSnapshot(1, n.appliedIndex(1), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if desc, err := b.Write(ctx); err == nil {
		t.Errorf("a cancelled Write returned %d bytes and no error", len(desc))
	}
	b.Abort() // after Write has returned: harmless
	if left := files(); len(left) != 0 {
		t.Errorf("an abandoned copy left %v", left)
	}
}

// A row larger than a batch's target size is copied in a batch of its own:
// a partition holding one would otherwise never be copied.
func TestARowLargerThanABatchIsCopied(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	seedVertices(t, src, 1, 1)
	big := bytes.Repeat([]byte{0xCD}, 6<<20)
	if err := src.data.ApplyOps([]kv.Op{
		{Key: kv.DataKey(1, []byte("small-before"), 1), Val: []byte("a")},
		{Key: kv.DataKey(1, []byte("the-big-one"), 1), Val: big},
		{Key: kv.DataKey(1, []byte("ubiquitous-after"), 1), Val: []byte("b")},
	}); err != nil {
		t.Fatal(err)
	}
	idx, desc := copyInto(t, src, dst, 1)
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	sameState(t, dst, src, 1)
}

// A copy that would leave the disk short is refused before any file is
// created: none is left behind, finished or half written.
func TestACopyIsRefusedUpFrontWhenTheDiskIsShort(t *testing.T) {
	n := singleNode(t)
	writeHistory(t, n)
	saved := freeBytes
	t.Cleanup(func() { freeBytes = saved })
	freeBytes = func(string) (uint64, error) { return 1 << 20, nil } // under any margin
	b, err := n.OpenSnapshot(1, n.appliedIndex(1), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if desc, err := b.Write(context.Background()); err == nil || !strings.Contains(err.Error(), "free") {
		t.Errorf("Write with the disk short = %d bytes, %v; want a refusal naming free space", len(desc), err)
	}
	left, err := filepath.Glob(filepath.Join(n.snapDir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("a refused copy left %v", left)
	}
}

// The estimate the up-front check uses can be far short of the copy, and
// the copy shares its disk with the data store, which fails every write on
// the node if the disk fills. So the build checks again at every batch,
// and gives up while the margin is still there, leaving nothing behind.
func TestACopyIsAbandonedWhenTheDiskRunsShortPartWay(t *testing.T) {
	n := singleNode(t)
	writeHistory(t, n)
	smallBatches(t, 64) // a batch or two per row
	saved := freeBytes
	t.Cleanup(func() { freeBytes = saved })
	var calls atomic.Int64
	freeBytes = func(string) (uint64, error) {
		if calls.Add(1) <= 2 {
			return 1 << 40, nil // the up-front check and the first batch
		}
		return 1 << 20, nil // under any margin
	}
	b, err := n.OpenSnapshot(1, n.appliedIndex(1), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if desc, err := b.Write(context.Background()); err == nil || !strings.Contains(err.Error(), "free") {
		t.Errorf("Write with the disk running short = %d bytes, %v; want a refusal naming free space", len(desc), err)
	}
	if calls.Load() < 3 {
		t.Errorf("free space was read %d times; the build never checked it after the first batch", calls.Load())
	}
	left, err := filepath.Glob(filepath.Join(n.snapDir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("an abandoned copy left %v", left)
	}
}

// A managed partition with no L -- an applied state from before L, here
// over a row -- has no timestamp to read a copy at that would keep out
// the writes landing under it. It is not copied, but not as a failure:
// raftx asks again soon. Its first close gives it an L, and then it is.
func TestAPartitionWithNoLIsCopiedOnceItHasOne(t *testing.T) {
	src := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = -1
	})
	legacy := binary.BigEndian.AppendUint64(nil, src.appliedIndex(1))
	if err := src.data.ApplyOpsAt(1, []kv.Op{
		{Key: kv.VertexStubKey(1, 9), Val: []byte("v")},
		{Key: kv.AppliedIndexKey(1), Val: legacy},
	}); err != nil {
		t.Fatal(err)
	}
	cs := &raftpb.ConfState{Voters: []uint64{1}}
	b, err := src.OpenSnapshot(1, src.appliedIndex(1), 1, cs)
	if !errors.Is(err, raftx.ErrCopyNotYet) {
		if b != nil {
			b.Abort()
		}
		t.Fatalf("OpenSnapshot with no L = %v, want raftx.ErrCopyNotYet", err)
	}

	if err := src.proposeClose(directCtx(t), 1, 0); err != nil {
		t.Fatal(err)
	}
	dst := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.CloseInterval = -1
	})
	idx, desc := copyInto(t, src, dst, 1)
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	sameState(t, dst, src, 1)
	if l := rawNewestTS(t, dst, 1); l == 0 || l != rawNewestTS(t, src, 1) {
		t.Errorf("L after install = %d, want the source's %d", l, rawNewestTS(t, src, 1))
	}
}

// A node counts the copies it builds and installs, and records which it
// installed. The install hook stops an install at a batch as a crash there
// would: the marker stays set, the staging file stays, and nothing is
// counted until an install finishes.
func TestCopiesAreCountedAndAnInstallStopsAtTheHookedBatch(t *testing.T) {
	smallBatches(t, 1<<10)
	src := openManagedNode(t)
	writeHistory(t, src)
	for vid := uint64(100); vid < 130; vid += 10 {
		seedVertices(t, src, 1, vid, vid+1, vid+2, vid+3, vid+4, vid+5, vid+6, vid+7, vid+8, vid+9)
	}
	stop := errors.New("killed here")
	var hooked atomic.Bool
	hooked.Store(true)
	dst := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.InstallBatchHook = func(_ uint32, batch int) error {
			if hooked.Load() && batch == 2 {
				return stop
			}
			return nil
		}
	})
	idx, desc := copyInto(t, src, dst, 1)
	if got := src.CopyStats(); got.Built != 1 || got.Installed != 0 {
		t.Errorf("source after one build: %+v, want one built and none installed", got)
	}

	err := dst.InstallSnapshot(1, idx, desc)
	if !errors.Is(err, stop) {
		t.Fatalf("install with the hook at batch 2: %v, want the hook's error", err)
	}
	if !dst.installing(1) {
		t.Error("an install stopped part way left no install marker")
	}
	if !staged(t, dst, desc) {
		t.Error("an install stopped part way lost its staging file")
	}
	if got := dst.CopyStats().Installed; got != 0 {
		t.Errorf("an unfinished install was counted: %d", got)
	}

	hooked.Store(false)
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	sameState(t, dst, src, 1)
	if got := dst.CopyStats().Installed; got != 1 {
		t.Errorf("installs counted: %d, want 1", got)
	}
	if got, want := dst.InstalledCopiesForTest(), []InstalledCopy{{Partition: 1, Index: idx, Term: 1}}; !slices.Equal(got, want) {
		t.Errorf("installed copies = %v, want %v", got, want)
	}
}

// A copy's rows are installed in several writes, and the store may flush
// and compact between them: another install drops its partition, which
// pushes everything written so far to the bottom of the tree. A key whose
// newest version is a tombstone must stay deleted once compaction is free
// to drop the tombstone. Written newest first, the tombstone reached the
// bottom alone and was dropped there, and the older version written after
// it, still above, became the key's value again: a deleted transaction
// lock reappeared on one replica in the chaos bank.
func TestADeletedRowStaysDeletedWhenItsVersionsLandInSeveralWrites(t *testing.T) {
	smallBatches(t, 1) // every version a batch of its own
	src := openManagedNode(t)
	writeHistory(t, src)
	var dst *Node
	dst = newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.InstallBatchHook = func(_ uint32, _ int) error {
			// Another partition's install, between two of this one's
			// writes.
			other := kv.DataKey(7, []byte("other"), 1)
			if err := dst.data.ApplyOpsAt(1, []kv.Op{{Key: other, Val: []byte("x")}}); err != nil {
				return err
			}
			return dst.data.DropPrefix(kv.PartitionPrefix(7))
		}
	})
	idx, desc := copyInto(t, src, dst, 1)
	// Every version is below the discard point: compaction may drop a
	// tombstone, and every version beneath it, as soon as it meets them.
	dst.data.SetDiscardBelow(math.MaxUint64 - 1)
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	got, want := dumpPartition(t, dst, 1), dumpPartition(t, src, 1)
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("deleted key %x is visible again: %q", k, v)
		}
	}
}

// An install held back batch after batch, as by a compaction that never
// comes, waits no longer than its budget in all, says so once, and then
// writes the rest of the copy without waiting: it runs on the partition's
// raft loop, which must not stop for as long as the store is busy.
func TestAnInstallStopsWaitingForCompactionOnceItsBudgetIsSpent(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	seedVertices(t, src, 1, 1)
	val := bytes.Repeat([]byte{0xCD}, 1<<10)
	ops := make([]kv.Op, 0, 512)
	for j := range 512 {
		ops = append(ops, kv.Op{Key: kv.DataKey(1, fmt.Appendf(nil, "row-%04d", j), 1), Val: val})
	}
	if err := src.data.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	smallBatches(t, 16<<10)
	idx, desc := copyInto(t, src, dst, 1)

	limit, budget := installPaceLimit, installPaceBudget
	installPaceLimit, installPaceBudget = 20*time.Millisecond, 100*time.Millisecond
	saved := paceWrites
	t.Cleanup(func() { installPaceLimit, installPaceBudget, paceWrites = limit, budget, saved })
	var waits []time.Duration
	paceWrites = func(_ *kv.Store, _ <-chan struct{}, limit time.Duration) (time.Duration, bool) {
		waits = append(waits, limit)
		time.Sleep(limit)
		return limit, true
	}
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatal(err)
	}
	var total time.Duration
	for _, w := range waits {
		total += w
	}
	if len(waits) != 5 || total != installPaceBudget {
		t.Errorf("the install waited %v, %v in all; want five waits of 20ms, the 100ms budget", waits, total)
	}
	if n := strings.Count(logs.String(), "has spent its"); n != 1 {
		t.Errorf("the spent budget was logged %d times, want once:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), "and goes on without it"); n != 5 {
		t.Errorf("%d waits that reached their limit were logged, want 5:\n%s", n, logs.String())
	}
	got, want := dumpPartition(t, dst, 1), dumpPartition(t, src, 1)
	if len(got) != len(want) {
		t.Fatalf("installed %d keys, source holds %d", len(got), len(want))
	}
	for k, v := range want {
		if !bytes.Equal(got[k], v) {
			t.Fatalf("key %x differs after the install", k)
		}
	}
}

// A node closed while an install waits for compaction closes promptly: the
// install stops waiting as the node begins to close, rather than at the
// end of its budget, which would hold the partition's raft loop, and the
// close waiting on it, for minutes.
func TestANodeClosedWhileAnInstallWaitsClosesPromptly(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	seedVertices(t, src, 1, 1)
	val := bytes.Repeat([]byte{0xEF}, 1<<10)
	ops := make([]kv.Op, 0, 128)
	for j := range 128 {
		ops = append(ops, kv.Op{Key: kv.DataKey(1, fmt.Appendf(nil, "row-%04d", j), 1), Val: val})
	}
	if err := src.data.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	smallBatches(t, 16<<10)
	idx, desc := copyInto(t, src, dst, 1)

	// Level 0 held full, as if compaction had stopped: each wait lasts
	// its whole limit unless the node stops it.
	saved := paceWrites
	t.Cleanup(func() { paceWrites = saved })
	waiting := make(chan struct{})
	var once sync.Once
	paceWrites = func(_ *kv.Store, stop <-chan struct{}, limit time.Duration) (time.Duration, bool) {
		once.Do(func() { close(waiting) })
		began := time.Now()
		select {
		case <-stop:
			return time.Since(began), false
		case <-time.After(limit):
			return limit, true
		}
	}
	// Counted among the node's loops, so that the close waits for the
	// install before it closes the store, as it waits for the raft loop
	// an install runs on.
	done := make(chan error, 1)
	dst.loops.Add(1)
	go func() {
		defer dst.loops.Done()
		done <- dst.InstallSnapshot(1, idx, desc)
	}()
	select {
	case <-waiting:
	case <-time.After(10 * time.Second):
		t.Fatal("the install never waited for compaction")
	}
	closed := time.Now()
	closing := make(chan error, 1)
	go func() { closing <- dst.Close() }()
	select {
	case err := <-closing:
		t.Logf("the node closed in %v (%v); the install returned %v", time.Since(closed).Round(time.Millisecond), err, <-done)
	case <-time.After(10 * time.Second):
		t.Fatal("the node did not close in 10s: the install went on waiting for compaction")
	}
}

// A newer copy arriving replaces the older ones of its partition, except a
// staged copy while the partition's install marker is set: an install cut
// off part way is redone from its staged file at the next start.
func TestANewerCopyKeepsOnlyAStagedFileAnInstallMayNeed(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	writeHistory(t, src)
	idx, desc := copyInto(t, src, dst, 1)
	d, err := snapfile.ParseDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	newer := d
	newer.Index = idx + 10
	files := nodeSnapshotFiles{dst}

	if err := dst.data.SetAuto(kv.InstallingKey(1), []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := files.Supersede(1, newer); err != nil {
		t.Fatal(err)
	}
	if !staged(t, dst, desc) {
		t.Fatal("a newer copy deleted the staged file of an install under way")
	}

	if err := dst.data.SetAuto(kv.InstallingKey(1), nil); err != nil {
		t.Fatal(err)
	}
	if err := files.Supersede(1, newer); err != nil {
		t.Fatal(err)
	}
	if staged(t, dst, desc) {
		t.Error("a newer copy left an older staged file that no install needs")
	}
}

// A staged copy raft has accepted -- its index and term are in raftdb's
// snapshot record -- but whose install has not set the marker yet, as
// between raft's save and the install, or after a crash between them, is
// what the install will read. A newer copy arriving then must not delete
// it, or the install fails and the group stops for good.
func TestANewerCopyKeepsTheStagedCopyRaftHasAccepted(t *testing.T) {
	src, dst := singleNode(t), singleNode(t)
	writeHistory(t, src)
	idx, desc := copyInto(t, src, dst, 1)
	d, err := snapfile.ParseDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	st, err := dst.raft.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ApplySnapshot(&raftpb.Snapshot{Data: desc, Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(d.Index), Term: proto.Uint64(d.Term),
		ConfState: &raftpb.ConfState{Voters: []uint64{1}},
	}}); err != nil {
		t.Fatal(err)
	}
	newer := d
	newer.Index, newer.Term = d.Index+10, d.Term+1
	if err := (nodeSnapshotFiles{dst}).Supersede(1, newer); err != nil {
		t.Fatal(err)
	}
	if !staged(t, dst, desc) {
		t.Fatal("a newer copy deleted the staged copy raft had accepted")
	}
	if err := dst.InstallSnapshot(1, idx, desc); err != nil {
		t.Fatalf("install the accepted copy: %v", err)
	}
	sameState(t, dst, src, 1)
}

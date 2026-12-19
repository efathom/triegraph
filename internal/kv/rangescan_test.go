package kv

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

// seedPartition writes vertices' rows across every tag a split has to move.
func seedPartition(t *testing.T, s *Store, pid uint32, vids ...uint64) {
	t.Helper()
	if err := s.Update(func(x *Txn) error {
		for _, v := range vids {
			if err := x.CreateVertex(pid, v, []uint16{7}); err != nil {
				return err
			}
			if err := x.SetEdgeLocal(pid, v, 3, v+1000, 0, nil); err != nil {
				return err
			}
			if err := x.Set(VertexPropKey(pid, v, 1), []byte("p")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestExtractRangeTakesOnlyTheRange(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	seedPartition(t, s, 1, 10, 20, 30, 40)

	ops, err := s.ExtractRange(1, 30, ^uint64(0), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) == 0 {
		t.Fatal("the extraction is empty")
	}
	for _, op := range ops {
		vid, ok := OwnerVID(op.Key)
		if !ok {
			t.Fatalf("extracted a key with no owning vertex: %x", op.Key)
		}
		if vid < 30 {
			t.Errorf("extracted vertex %d, which is below the range", vid)
		}
		if got := PartitionOf(op.Key); got != 2 {
			t.Errorf("extracted key is under partition %d, want the new 2", got)
		}
	}
}

// The in-adjacency of a moved vertex must move WITH it.
func TestExtractRangeMovesInEdgesOfMovedVertices(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	// An edge 10 -> 50: the out-row is owned by 10, the in-row by 50.
	if err := s.Update(func(x *Txn) error { return x.SetEdgeLocal(1, 10, 3, 50, 0, nil) }); err != nil {
		t.Fatal(err)
	}
	ops, err := s.ExtractRange(1, 50, ^uint64(0), 2)
	if err != nil {
		t.Fatal(err)
	}
	var sawIn bool
	for _, op := range ops {
		switch Tag(op.Key[PIDLen]) {
		case TagAdjIn:
			sawIn = true
		case TagAdjOut:
			t.Error("the out-edge of vertex 10 moved with vertex 50's range")
		}
	}
	if !sawIn {
		t.Error("vertex 50's in-edge did not move with it")
	}
}

// Index rows are keyed by label first and vid last, so they can only be
// selected by scanning. They must still move.
func TestExtractRangeMovesIndexRows(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	seedPartition(t, s, 1, 10, 90)

	ops, err := s.ExtractRange(1, 50, ^uint64(0), 2)
	if err != nil {
		t.Fatal(err)
	}
	var sawLabel bool
	for _, op := range ops {
		if Tag(op.Key[PIDLen]) == TagLabelIndex {
			sawLabel = true
			if vid, _ := OwnerVID(op.Key); vid != 90 {
				t.Errorf("label-index row for vertex %d was extracted; only 90 is in range", vid)
			}
		}
	}
	if !sawLabel {
		t.Error("no label-index row moved; the index tags are not being scanned")
	}
}

// Per-partition singletons must NOT move: two partitions cannot share one
// vertex-id counter.
func TestExtractRangeLeavesPartitionSingletons(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.Update(func(x *Txn) error {
		if _, err := x.NextVertexID(1); err != nil {
			return err
		}
		return x.Set(AppliedIndexKey(1), make([]byte, 8))
	}); err != nil {
		t.Fatal(err)
	}
	ops, err := s.ExtractRange(1, 0, ^uint64(0), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		switch Tag(op.Key[PIDLen]) {
		case TagStats, TagApplyState:
			t.Errorf("a per-partition key (%#x) was extracted into the new partition",
				Tag(op.Key[PIDLen]))
		}
	}
}

func TestDeleteRangeRemovesExactlyTheRange(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	seedPartition(t, s, 1, 10, 90)

	if err := s.DeleteRange(1, 50, ^uint64(0), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		return x.ScanPrefix(PartitionPrefix(1), func(k, _ []byte) error {
			if vid, ok := OwnerVID(k); ok && vid >= 50 {
				t.Errorf("vertex %d survived DeleteRange", vid)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		ok, err := x.VertexExists(1, 10)
		if err != nil {
			return err
		}
		if !ok {
			t.Error("DeleteRange removed a vertex below the range")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// PartitionSize reads SST tables, so it reports nothing until a memtable is
// flushed. A small memtable is what makes that observable in a test; in
// production the threshold it feeds is 16 GiB, and anything unflushed is
// far below it.
func TestPartitionSizeGrowsOnceFlushed(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir(), MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	before, err := s.PartitionSize(1)
	if err != nil {
		t.Fatal(err)
	}
	// Values stay under ValueThreshold so they land in the LSM tree rather
	// than the value log, which EstimateSize does not see.
	val := make([]byte, 512)
	for i := uint64(1); i <= 20_000; i++ {
		if err := s.Update(func(x *Txn) error {
			return x.Set(VertexPropKey(1, i, 1), val)
		}); err != nil {
			t.Fatal(err)
		}
	}
	after, err := s.PartitionSize(1)
	if err != nil {
		t.Fatal(err)
	}
	if after <= before {
		t.Errorf("PartitionSize went %d -> %d after ~10 MiB of LSM data", before, after)
	}
}

// PartitionSize cannot fail: EstimateSize sums table metadata and returns
// (onDisk, uncompressed), not (size, error). An empty or unflushed
// partition reports zero with a nil error — zero is a valid answer there,
// not a swallowed failure.
func TestPartitionSizeEmptyIsZeroWithoutError(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir(), MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	size, err := s.PartitionSize(1)
	if err != nil {
		t.Fatalf("PartitionSize on an empty store = %v, want nil", err)
	}
	if size != 0 {
		t.Errorf("PartitionSize on an empty store = %d, want 0", size)
	}
}

func TestVIDRange(t *testing.T) {
	r := VIDRange{Lo: 10, Hi: 20}
	if !r.Contains(10) || r.Contains(20) || r.Contains(9) {
		t.Error("Contains is not half-open [Lo, Hi)")
	}
	if !(VIDRange{Lo: 10, Hi: 20}).Adjacent(VIDRange{Lo: 20, Hi: 30}) {
		t.Error("abutting ranges are not reported adjacent")
	}
	if (VIDRange{Lo: 10, Hi: 20}).Adjacent(VIDRange{Lo: 21, Hi: 30}) {
		t.Error("ranges with a gap were reported adjacent")
	}
	if !(VIDRange{Lo: 5, Hi: 5}).Empty() {
		t.Error("an empty range is not reported empty")
	}
}

// A partition that split a range away and later absorbs it back holds the
// split's tombstones for every row of that range, at the split's
// timestamp. The rows coming back keep their own versions, most of them
// older than those tombstones; a merge that only copies them leaves every
// row nobody wrote since the split hidden behind its parent's tombstone.
// MergeRange must land the donor's view of the range, at every timestamp.
func TestMergeRangeBackIntoTheParentShadowsNothing(t *testing.T) {
	s := smallManagedStore(t)
	stub, label := VertexStubKey(1, 60), LabelIndexKey(1, 7, 60)
	bal := VertexPropKey(1, 60, 2)
	if err := s.ApplyOpsAt(10, []Op{{Key: stub}, {Key: label}, {Key: bal, Val: []byte("1000")}}); err != nil {
		t.Fatal(err)
	}
	// The split at 20: partition 2 takes [50, 100), partition 1 tombstones it.
	moved, err := s.ExtractRange(1, 50, 100, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyVersionedOps(moved); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteRange(1, 50, 100, 20); err != nil {
		t.Fatal(err)
	}
	// A write to the child after the split, and a delete of a row there.
	if err := s.ApplyOpsAt(30, []Op{{Key: VertexPropKey(2, 60, 2), Val: []byte("993")}}); err != nil {
		t.Fatal(err)
	}
	// The merge back at 40.
	back, err := s.MergeRange(2, 50, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyVersionedOps(back); err != nil {
		t.Fatal(err)
	}
	for _, ts := range []uint64{10, 20, 25, 30, 40, 50} {
		for _, k := range [][]byte{stub, label, bal} {
			wantV, wantOK := present(t, s, ts, RewritePID(k, 2))
			gotV, gotOK := present(t, s, ts, k)
			if gotOK != wantOK || gotV != wantV {
				t.Errorf("at %d, row %x: the acceptor reads %q,%v; the donor read %q,%v",
					ts, k, gotV, gotOK, wantV, wantOK)
			}
		}
	}
}

// An external-id entry moves with the vertex its value names, though the
// vertex is not in its key; a split tombstones it in the parent, and a
// merge back restores it there.
func TestExtIDEntriesMoveWithTheirVertex(t *testing.T) {
	s := smallManagedStore(t)
	vid8 := func(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }
	in, out := ExtIDKey(1, 7, 1060), ExtIDKey(1, 7, 1010)
	if err := s.ApplyOpsAt(10, []Op{{Key: in, Val: vid8(60)}, {Key: out, Val: vid8(10)}}); err != nil {
		t.Fatal(err)
	}
	moved, err := s.ExtractRange(1, 50, 100, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(moved) != 1 || !bytes.Equal(moved[0].Key, RewritePID(in, 2)) || moved[0].Version != 10 {
		t.Fatalf("split extracted %+v, want only the entry of vertex 60 at its version", moved)
	}
	if err := s.ApplyVersionedOps(moved); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteRange(1, 50, 100, 20); err != nil {
		t.Fatal(err)
	}
	if _, ok := present(t, s, 20, in); ok {
		t.Error("the moved vertex's entry is still live in the parent after the split")
	}
	if _, ok := present(t, s, 20, out); !ok {
		t.Error("the split tombstoned an entry of a vertex it did not move")
	}
	if v, ok := present(t, s, 20, RewritePID(in, 2)); !ok || v != string(vid8(60)) {
		t.Errorf("the child's entry = %x,%v", v, ok)
	}
	back, err := s.MergeRange(2, 50, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyVersionedOps(back); err != nil {
		t.Fatal(err)
	}
	if v, ok := present(t, s, 30, in); !ok || v != string(vid8(60)) {
		t.Errorf("after the merge back the parent's entry = %x,%v, want vertex 60", v, ok)
	}
}

// MemoryStats reports the block cache filling as a scan reads the store,
// and never past its configured size, which is what lets a test of a long
// read tell a cache reaching its bound from memory growing with the data.
func TestMemoryStatsReportTheBlockCacheWithinItsBound(t *testing.T) {
	const limit = 1 << 20
	s, err := Open(Options{Dir: t.TempDir(), MemTableSize: 1 << 20, BlockCacheSize: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	val := make([]byte, 512)
	for i := uint64(1); i <= 20_000; i++ {
		if err := s.Update(func(x *Txn) error {
			return x.Set(VertexPropKey(1, i, 1), val)
		}); err != nil {
			t.Fatal(err)
		}
	}
	st := s.MemoryStats()
	if st.BlockCacheLimit != limit || st.MemTableSize != 1<<20 || st.MemTableArena <= st.MemTableSize ||
		st.NumMemtables == 0 || st.L0Stall == 0 {
		t.Fatalf("bounds = %+v", st)
	}
	// Twice the cache's size, so that it fills and evicts.
	for range 2 {
		if err := s.ScanVersions(PartitionPrefix(1), func(Op) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	// Ristretto admits entries through a buffer, so the cost lands shortly
	// after the reads.
	deadline := time.Now().Add(5 * time.Second)
	for st = s.MemoryStats(); st.BlockCacheBytes == 0 && time.Now().Before(deadline); st = s.MemoryStats() {
		time.Sleep(10 * time.Millisecond)
	}
	if st.BlockCacheBytes == 0 || st.BlockCacheBytes > st.BlockCacheLimit {
		t.Errorf("block cache holds %d bytes after the scans; want some, and at most %d", st.BlockCacheBytes, st.BlockCacheLimit)
	}
}

// bulkWrite writes batches of rows into a fresh store with tiny memtables,
// calling pace before each, and returns the most tables level 0 held after
// any batch. About 22 MB in all, through 256 KiB memtables: some ninety
// flushes, enough for an unpaced writer to fill level 0 to Badger's stall.
func bulkWrite(t *testing.T, pace func(*Store)) (most, full int) {
	t.Helper()
	s, err := Open(Options{Dir: t.TempDir(), MemTableSize: 256 << 10, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	o := s.db.Opts()
	full = PaceLevelZero(o.NumLevelZeroTables, o.NumLevelZeroTablesStall)
	val := make([]byte, 900)
	for b := range 60 {
		pace(s)
		ops := make([]Op, 0, 400)
		for i := range 400 {
			ops = append(ops, Op{Key: VertexPropKey(1, uint64(b*400+i+1), 1), Val: val, Version: uint64(b + 1)})
		}
		if err := s.ApplyVersionedOps(ops); err != nil {
			t.Fatal(err)
		}
		most = max(most, s.MemoryStats().L0Tables)
	}
	return most, full
}

// A bulk writer that paces itself with PaceWrites keeps level 0 short of
// Badger's stall, where flushes stop and memtables queue up in memory, the
// memory a snapshot install of a large partition would otherwise pile up.
// The same writes unpaced reach the stall, which is what shows the pacing
// at work.
func TestPaceWritesKeepsLevelZeroShortOfTheStall(t *testing.T) {
	unpaced, full := bulkWrite(t, func(*Store) {})
	paced, _ := bulkWrite(t, func(s *Store) {
		if _, gaveUp := s.PaceWrites(nil, time.Minute); gaveUp {
			t.Fatal("level 0 did not drain in a minute")
		}
	})
	t.Logf("level 0 peaked at %d tables unpaced and %d paced; pacing waits at %d", unpaced, paced, full)
	// A batch written just below the mark can flush a memtable or two
	// before compaction takes level 0 again.
	if paced > full+2 {
		t.Errorf("paced, level 0 reached %d tables; it should stay within two of %d", paced, full)
	}
	// The control depends on the writer outrunning compaction. Under -race
	// on two cores the writer can be slowed as much as the compactors, and
	// then nothing piles up either way: the run shows nothing about the
	// pacing, which is inconclusive, not a failure.
	if unpaced <= full+2 {
		t.Skipf("unpaced, level 0 reached only %d tables: this machine did not outrun compaction, "+
			"so the pacing was not tested", unpaced)
	}
}

// holdLevelZero makes every store's level 0 read n tables, as if
// compaction had stopped with it full, until the test ends.
func holdLevelZero(t *testing.T, n int) {
	saved := levelZero
	levelZero = func(*Store) int { return n }
	t.Cleanup(func() { levelZero = saved })
}

// A wait for a compaction that does not come gives up at its limit and
// says so, so that the writer can go on.
func TestPaceWritesGivesUpAtItsLimit(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	holdLevelZero(t, 100)
	waited, gaveUp := s.PaceWrites(nil, 200*time.Millisecond)
	if !gaveUp || waited < 200*time.Millisecond || waited > 5*time.Second {
		t.Errorf("PaceWrites = %v, %v; want it to give up after about 200ms", waited, gaveUp)
	}
}

// A store that closes stops a writer's wait at once: the writer has
// nothing to wait for, and a node closing must not wait behind it.
func TestPaceWritesStopsWhenTheStoreCloses(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	holdLevelZero(t, 100)
	done := make(chan time.Duration)
	go func() {
		waited, _ := s.PaceWrites(nil, time.Minute)
		done <- waited
	}()
	time.Sleep(200 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case waited := <-done:
		t.Logf("the wait ended %v after it began", waited)
	case <-time.After(5 * time.Second):
		t.Fatal("PaceWrites went on waiting after the store closed")
	}
	if waited, gaveUp := s.PaceWrites(nil, time.Minute); waited > time.Second || gaveUp {
		t.Errorf("PaceWrites on a closed store = %v, %v; want it to return at once", waited, gaveUp)
	}
}

// A writer whose owner is shutting down stops waiting at once, even with
// the store still open and level 0 still full.
func TestPaceWritesStopsWhenAskedTo(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	holdLevelZero(t, 100)
	stop := make(chan struct{})
	time.AfterFunc(200*time.Millisecond, func() { close(stop) })
	waited, gaveUp := s.PaceWrites(stop, time.Minute)
	if gaveUp || waited > 5*time.Second {
		t.Errorf("PaceWrites = %v, %v; want it to stop about 200ms in, when asked", waited, gaveUp)
	}
}

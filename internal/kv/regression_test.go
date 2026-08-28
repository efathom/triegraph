package kv

import (
	"bytes"
	"errors"
	"testing"

	"triegraph/internal/index"
)

func openTest(t *testing.T, opts Options) *Store {
	t.Helper()
	opts.InMemory = true
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// B2: Store.Open uses badger.Open (managedTxns=false), but ViewAt(ts != 0)
// called NewTransactionAt, which panics in that mode. The snapshot-read
// path must report the limitation, not crash the process.
func TestViewAtSnapshotOnUnmanagedStoreErrors(t *testing.T) {
	s := openTest(t, Options{})
	err := s.ViewAt(5, func(*Txn) error { return nil })
	if err == nil {
		t.Fatal("ViewAt(5) on an unmanaged store returned nil, want an error")
	}
	if !errors.Is(err, ErrUnmanaged) {
		t.Fatalf("err = %v, want ErrUnmanaged", err)
	}
}

// ts == 0 means "latest" and must keep working in both modes.
func TestViewAtLatestWorksInBothModes(t *testing.T) {
	for _, managed := range []bool{false, true} {
		s := openTest(t, Options{Managed: managed})
		if err := s.ViewAt(0, func(*Txn) error { return nil }); err != nil {
			t.Errorf("managed=%v: ViewAt(0) = %v", managed, err)
		}
	}
}

// B2: a managed store serves reads at a specific timestamp — the point of
// the ts parameter (spec §7.3 snapshot isolation).
func TestManagedStoreReadsAtTimestamp(t *testing.T) {
	s := openTest(t, Options{Managed: true})
	key := VertexStubKey(1, 7)

	if err := s.UpdateAt(10, func(x *Txn) error { return x.Set(key, []byte("v10")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateAt(20, func(x *Txn) error { return x.Set(key, []byte("v20")) }); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		ts   uint64
		want string
	}{{10, "v10"}, {15, "v10"}, {20, "v20"}, {0, "v20"}} {
		var got []byte
		if err := s.ViewAt(tc.ts, func(x *Txn) error {
			v, err := x.Get(key)
			got = v
			return err
		}); err != nil {
			t.Fatalf("ts=%d: %v", tc.ts, err)
		}
		if string(got) != tc.want {
			t.Errorf("read at ts=%d = %q, want %q", tc.ts, got, tc.want)
		}
	}
}

// B2: Update is the unmanaged write path; UpdateAt is the managed one.
// Using the wrong one must error rather than panic inside Badger.
func TestUpdateModeMismatchErrors(t *testing.T) {
	managed := openTest(t, Options{Managed: true})
	if err := managed.Update(func(*Txn) error { return nil }); !errors.Is(err, ErrManaged) {
		t.Errorf("Update on a managed store = %v, want ErrManaged", err)
	}
	unmanaged := openTest(t, Options{})
	if err := unmanaged.UpdateAt(1, func(*Txn) error { return nil }); !errors.Is(err, ErrUnmanaged) {
		t.Errorf("UpdateAt on an unmanaged store = %v, want ErrUnmanaged", err)
	}
}

// B2: StreamTo called NewStreamAt, which also panics in unmanaged mode.
// Backup must work in both modes: a full backup on an unmanaged store, an
// incremental one from `since` on a managed store.
func TestStreamToBacksUpInBothModes(t *testing.T) {
	unmanaged := openTest(t, Options{})
	if err := unmanaged.Update(func(x *Txn) error {
		return x.Set(VertexStubKey(1, 1), []byte("a"))
	}); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := unmanaged.StreamTo(&buf, 0); err != nil {
		t.Fatalf("unmanaged StreamTo: %v", err)
	}
	if buf.Len() == 0 {
		t.Error("unmanaged backup wrote nothing")
	}

	// Incremental: `since` is a lower bound on versions, so a backup from
	// ts 10 carries the ts-20 write and not the ts-5 one.
	managed := openTest(t, Options{Managed: true})
	if err := managed.UpdateAt(5, func(x *Txn) error {
		return x.Set(VertexStubKey(1, 1), []byte("old"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := managed.UpdateAt(20, func(x *Txn) error {
		return x.Set(VertexStubKey(1, 2), []byte("new"))
	}); err != nil {
		t.Fatal(err)
	}
	var mbuf bytes.Buffer
	if err := managed.StreamTo(&mbuf, 10); err != nil {
		t.Fatalf("managed StreamTo: %v", err)
	}
	if mbuf.Len() == 0 {
		t.Fatal("incremental backup wrote nothing")
	}
	if !bytes.Contains(mbuf.Bytes(), []byte("new")) {
		t.Error("incremental backup omitted the write after `since`")
	}
	if bytes.Contains(mbuf.Bytes(), []byte("old")) {
		t.Error("incremental backup included a write before `since`")
	}
}

// An incremental backup on an unmanaged store cannot honour `since`.
func TestStreamToIncrementalRequiresManaged(t *testing.T) {
	s := openTest(t, Options{})
	if err := s.StreamTo(&bytes.Buffer{}, 10); !errors.Is(err, ErrUnmanaged) {
		t.Errorf("StreamTo(since=10) on an unmanaged store = %v, want ErrUnmanaged", err)
	}
}

// B2: the cursor open path took the same panicking branch.
func TestNewAdjCursorSnapshotOnUnmanagedStoreErrors(t *testing.T) {
	s := openTest(t, Options{})
	if _, err := s.NewAdjCursor(5, 1, 1, 1); !errors.Is(err, ErrUnmanaged) {
		t.Fatalf("err = %v, want ErrUnmanaged", err)
	}
}

// B7: an adjacency run holds one key per edge, so parallel edges repeat a
// dst. The cursor is one trie level and must expose each dst once.
func TestAdjCursorCollapsesParallelEdges(t *testing.T) {
	s := openTest(t, Options{})
	const pid, src, etype = uint32(1), uint64(100), uint16(7)
	if err := s.Update(func(x *Txn) error {
		for _, e := range []struct{ dst, seq uint64 }{
			{5, 0}, {5, 1}, {5, 2}, {8, 0}, {13, 0}, {13, 1},
		} {
			if err := x.SetEdgeLocal(pid, src, etype, e.dst, e.seq, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	c, err := s.NewAdjCursor(0, pid, src, etype)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var got []uint64
	for ; !c.AtEnd(); c.Next() {
		got = append(got, c.Key())
	}
	want := []uint64{5, 8, 13}
	if len(got) != len(want) {
		t.Fatalf("cursor yielded %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("cursor yielded %v, want %v", got, want)
		}
	}
}

// B7 (cont.): a Seek landing inside a run of parallel edges exposes the run
// once, and the following Next skips the rest of it.
func TestAdjCursorSeekIntoParallelEdgeRun(t *testing.T) {
	s := openTest(t, Options{})
	const pid, src, etype = uint32(1), uint64(100), uint16(7)
	if err := s.Update(func(x *Txn) error {
		for _, e := range []struct{ dst, seq uint64 }{{5, 0}, {9, 0}, {9, 1}, {9, 2}, {12, 0}} {
			if err := x.SetEdgeLocal(pid, src, etype, e.dst, e.seq, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c, err := s.NewAdjCursor(0, pid, src, etype)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c.Seek(9)
	if c.AtEnd() || c.Key() != 9 {
		t.Fatalf("after Seek(9): AtEnd=%v Key=%d", c.AtEnd(), c.Key())
	}
	if !c.Next() {
		t.Fatal("Next() reported exhausted; want 12")
	}
	if c.Key() != 12 {
		t.Errorf("Key after Next = %d, want 12", c.Key())
	}
}

// C1: Close is idempotent — operators release cursors on both the
// exhaustion and error paths, and may do so twice.
func TestAdjCursorCloseIsIdempotent(t *testing.T) {
	s := openTest(t, Options{})
	c, err := s.NewAdjCursor(0, 1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	c.Close()
}

var _ index.Cursor = (*AdjCursor)(nil)

// D10: FirstLabelVertex scanned the whole index for labels[0] and issued a
// point-get per candidate. Driving the scan from the rarest label makes the
// work proportional to the smallest label set, not the caller's argument
// order — and the answer must not depend on that order either.
func TestFirstLabelVertexIsOrderIndependent(t *testing.T) {
	s := openTest(t, Options{})
	const pid = uint32(1)
	const common, rare = uint16(1), uint16(2)
	if err := s.Update(func(x *Txn) error {
		for vid := uint64(1); vid <= 50; vid++ {
			if err := x.CreateVertex(pid, vid, []uint16{common}); err != nil {
				return err
			}
		}
		// Only vertex 42 carries both labels.
		return x.CreateVertex(pid, 42, []uint16{common, rare})
	}); err != nil {
		t.Fatal(err)
	}

	for _, labels := range [][]uint16{{common, rare}, {rare, common}} {
		if err := s.ViewAt(0, func(x *Txn) error {
			vid, found, err := x.FirstLabelVertex(pid, labels)
			if err != nil {
				return err
			}
			if !found {
				t.Errorf("labels=%v: not found, want vid 42", labels)
			} else if vid != 42 {
				t.Errorf("labels=%v: vid = %d, want 42", labels, vid)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFirstLabelVertexNoMatch(t *testing.T) {
	s := openTest(t, Options{})
	if err := s.Update(func(x *Txn) error { return x.CreateVertex(1, 1, []uint16{1}) }); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		_, found, err := x.FirstLabelVertex(1, []uint16{1, 2})
		if found {
			t.Error("found a vertex carrying both labels, want none")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// D11: NextVertexID read the counter with BigEndian.Uint64 without checking
// the length, so a short or corrupt value panicked instead of erroring.
func TestNextVertexIDRejectsCorruptCounter(t *testing.T) {
	s := openTest(t, Options{})
	if err := s.Update(func(x *Txn) error {
		return x.Set(NextVertexIDKey(1), []byte{1, 2, 3})
	}); err != nil {
		t.Fatal(err)
	}
	err := s.Update(func(x *Txn) error {
		_, err := x.NextVertexID(1)
		return err
	})
	if err == nil {
		t.Fatal("NextVertexID over a corrupt counter returned nil, want an error")
	}
}

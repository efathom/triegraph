package raftdb

import (
	"errors"
	"testing"

	badger "github.com/dgraph-io/badger/v4"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func ents(idxTerm ...[2]uint64) []*raftpb.Entry {
	out := make([]*raftpb.Entry, 0, len(idxTerm))
	for _, it := range idxTerm {
		i, term := it[0], it[1]
		out = append(out, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(term), Data: []byte{byte(i)}})
	}
	return out
}

// A fresh group must present the same empty log MemoryStorage does: first
// index 1, last index 0, term 0 for the dummy entry at index 0.
func TestEmptyGroupMatchesMemoryStorage(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	ms := raft.NewMemoryStorage()
	for _, c := range []struct {
		name      string
		got, want func() (uint64, error)
	}{
		{"FirstIndex", s.FirstIndex, ms.FirstIndex},
		{"LastIndex", s.LastIndex, ms.LastIndex},
		{"Term(0)", func() (uint64, error) { return s.Term(0) }, func() (uint64, error) { return ms.Term(0) }},
	} {
		g, gerr := c.got()
		w, werr := c.want()
		if g != w || !errors.Is(gerr, werr) {
			t.Errorf("%s = %d,%v; MemoryStorage = %d,%v", c.name, g, gerr, w, werr)
		}
	}
}

// Entries must agree with MemoryStorage across the whole range, including the
// two sentinel errors raft branches on.
//
// The sweep stops at hi = LastIndex()+1 because MemoryStorage *panics* past
// that rather than returning an error; TestEntriesPastTheEndIsUnavailable
// covers what this implementation does there instead.
func TestEntriesMatchMemoryStorage(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	ms := raft.NewMemoryStorage()
	e := ents([2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 2}, [2]uint64{4, 2}, [2]uint64{5, 3})
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := ms.Append(e); err != nil {
		t.Fatal(err)
	}
	const maxHi = 6 // LastIndex() + 1
	for lo := uint64(0); lo <= maxHi; lo++ {
		for hi := lo; hi <= maxHi; hi++ {
			got, gerr := s.Entries(lo, hi, 1<<20)
			want, werr := ms.Entries(lo, hi, 1<<20)
			if !errors.Is(gerr, werr) {
				t.Fatalf("Entries(%d,%d) err = %v, want %v", lo, hi, gerr, werr)
			}
			if len(got) != len(want) {
				t.Fatalf("Entries(%d,%d) = %d entries, want %d", lo, hi, len(got), len(want))
			}
			for i := range got {
				if got[i].GetIndex() != want[i].GetIndex() || got[i].GetTerm() != want[i].GetTerm() {
					t.Fatalf("Entries(%d,%d)[%d] = %d/%d, want %d/%d",
						lo, hi, i, got[i].GetIndex(), got[i].GetTerm(), want[i].GetIndex(), want[i].GetTerm())
				}
			}
		}
	}
}

// Asking beyond the end must be an error, not a panic and not a short read:
// raft reads ErrUnavailable as "this node cannot serve that, send a snapshot".
func TestEntriesPastTheEndIsUnavailable(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Entries(1, 4, 1<<20); !errors.Is(err, raft.ErrUnavailable) {
		t.Errorf("Entries(1,4) over a 2-entry log err = %v, want ErrUnavailable", err)
	}
}

// maxSize must not starve raft: the contract is "at least one entry".
func TestEntriesReturnsAtLeastOneEntry(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 1})); err != nil {
		t.Fatal(err)
	}
	got, err := s.Entries(1, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Errorf("Entries with maxSize 0 returned %d entries, want exactly 1", len(got))
	}
}

// Term(i) must answer for i in [FirstIndex()-1, LastIndex()] and report
// ErrCompacted below that — the check raft uses to decide a follower needs a
// snapshot rather than entries.
func TestTermBoundaries(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 5})); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Term(2); err != nil || got != 5 {
		t.Errorf("Term(2) = %d, %v; want 5, nil", got, err)
	}
	if _, err := s.Term(3); !errors.Is(err, raft.ErrUnavailable) {
		t.Errorf("Term(3) err = %v, want ErrUnavailable", err)
	}
}

// The ConfVer is written with the ConfState and survives a reopen; a store
// that never had one reads 0 at 0.
func TestTheConfVerSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(4)
	if err != nil {
		t.Fatal(err)
	}
	if ver, at := s.ConfVer(); ver != 0 || at != 0 {
		t.Fatalf("a new store's ConfVer is %d at %d, want 0 at 0", ver, at)
	}
	if err := s.SetConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 5, 40); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	s2, err := db2.Storage(4)
	if err != nil {
		t.Fatal(err)
	}
	if ver, at := s2.ConfVer(); ver != 5 || at != 40 {
		t.Fatalf("the ConfVer after reopen is %d at %d, want 5 at 40", ver, at)
	}
	if _, cs, _ := s2.InitialState(); len(cs.GetVoters()) != 2 {
		t.Fatalf("the ConfState after reopen is %v, want voters 1 and 2", cs)
	}
}

// The whole point of the package: state has to survive the process.
func TestStateSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(4)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 2})); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(&raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(9), Commit: proto.Uint64(2)}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	s2, err := db2.Storage(4)
	if err != nil {
		t.Fatal(err)
	}
	hs, _, err := s2.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if hs.GetTerm() != 2 || hs.GetVote() != 9 || hs.GetCommit() != 2 {
		t.Errorf("HardState after reopen = %+v, want term 2 vote 9 commit 2", hs)
	}
	if li, _ := s2.LastIndex(); li != 2 {
		t.Errorf("LastIndex after reopen = %d, want 2", li)
	}
	if term, err := s2.Term(2); err != nil || term != 2 {
		t.Errorf("Term(2) after reopen = %d, %v; want 2, nil", term, err)
	}
}

// InitialState and Snapshot must hand out copies: raft retains and mutates
// what it is handed, and writing through the shared pointer would rewrite
// the store's cached state without a persist.
func TestInitialStateAndSnapshotReturnCopies(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(&raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(9), Commit: proto.Uint64(2)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetConfState(&raftpb.ConfState{Voters: []uint64{1, 2, 3}}, 0, 0); err != nil {
		t.Fatal(err)
	}
	cs := &raftpb.ConfState{Voters: []uint64{1}}
	if _, err := s.CreateSnapshot(2, cs, []byte("state")); err != nil {
		t.Fatal(err)
	}

	hs, conf, err := s.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	hs.Term, hs.Vote, hs.Commit = proto.Uint64(99), proto.Uint64(99), proto.Uint64(99)
	conf.Voters[0] = 99
	hs2, conf2, err := s.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if hs2.GetTerm() != 2 || hs2.GetVote() != 9 || hs2.GetCommit() != 2 {
		t.Errorf("HardState after mutating the return = %+v, want term 2 vote 9 commit 2", hs2)
	}
	if len(conf2.GetVoters()) != 3 || conf2.GetVoters()[0] != 1 {
		t.Errorf("ConfState after mutating the return = %v, want [1 2 3]", conf2.GetVoters())
	}

	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	snap.Data[0] = 'X'
	snap.Metadata.Index = proto.Uint64(99)
	snap2, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if string(snap2.Data) != "state" || snap2.GetMetadata().GetIndex() != 2 {
		t.Errorf("Snapshot after mutating the return = %q/%d, want state/2",
			snap2.Data, snap2.GetMetadata().GetIndex())
	}
}

// A new leader overwrites a follower's tail. If Append only writes over the
// overlap, a shorter new log leaves the old tail behind and LastIndex keeps
// reporting entries from a term that lost.
func TestAppendTruncatesConflictingSuffix(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 1}, [2]uint64{4, 1})); err != nil {
		t.Fatal(err)
	}
	// A new leader in term 2 replaces index 3 and stops there.
	if err := s.Append(ents([2]uint64{3, 2})); err != nil {
		t.Fatal(err)
	}
	if li, _ := s.LastIndex(); li != 3 {
		t.Fatalf("LastIndex = %d, want 3 — the stale tail was not removed", li)
	}
	if term, err := s.Term(3); err != nil || term != 2 {
		t.Errorf("Term(3) = %d, %v; want 2, nil", term, err)
	}
	if _, err := s.Entries(4, 5, 1<<20); !errors.Is(err, raft.ErrUnavailable) {
		t.Errorf("Entries(4,5) err = %v, want ErrUnavailable", err)
	}
}

// ApplySnapshot replaces the log wholesale.
func TestApplySnapshotResetsTheLog(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	snap := &raftpb.Snapshot{
		Data: []byte("state"),
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(10),
			Term:      proto.Uint64(3),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	if err := s.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if fi, _ := s.FirstIndex(); fi != 11 {
		t.Errorf("FirstIndex = %d, want 11", fi)
	}
	if li, _ := s.LastIndex(); li != 10 {
		t.Errorf("LastIndex = %d, want 10", li)
	}
	if term, err := s.Term(10); err != nil || term != 3 {
		t.Errorf("Term(10) = %d, %v; want 3, nil (the snapshot's term must survive)", term, err)
	}
	if _, err := s.Entries(1, 3, 1<<20); !errors.Is(err, raft.ErrCompacted) {
		t.Errorf("Entries over the snapshotted range err = %v, want ErrCompacted", err)
	}
	if _, cs, _ := s.InitialState(); len(cs.GetVoters()) != 3 {
		t.Error("ApplySnapshot did not persist the snapshot's ConfState")
	}
	// Re-applying an older snapshot must be refused, not silently rewind the log.
	if err := s.ApplySnapshot(snap); !errors.Is(err, raft.ErrSnapOutOfDate) {
		t.Errorf("re-applying the same snapshot returned %v, want ErrSnapOutOfDate", err)
	}
}

// GATE: an absent snapshot is an ERROR, never an empty snapshot.
//
// raft asks for a snapshot when a follower has fallen behind the leader's
// compacted log, and it panics — "need non-empty snapshot" — if what comes
// back is empty. Returning ErrSnapshotTemporarilyUnavailable is the
// documented way to say "not yet"; raft backs off and asks again.
//
// This is the regression test for a crash that killed whole nodes under the
// nemesis and aborted a 30-minute exit-gate run before it checked a single
// invariant.
func TestSnapshotIsUnavailableRatherThanEmpty(t *testing.T) {
	db := openTestDB(t)
	st, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}

	snap, err := st.Snapshot()
	if !errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
		t.Fatalf("Snapshot with none stored = (%v, %v), want ErrSnapshotTemporarilyUnavailable",
			snap, err)
	}
	if snap != nil && !raft.IsEmptySnap(snap) {
		t.Errorf("an error answer also returned a snapshot: %v", snap)
	}

	// Once one exists it comes back normally.
	if err := st.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	cs := &raftpb.ConfState{Voters: []uint64{1}}
	if _, err := st.CreateSnapshot(2, cs, []byte("state")); err != nil {
		t.Fatal(err)
	}
	got, err := st.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot after CreateSnapshot: %v", err)
	}
	if raft.IsEmptySnap(got) {
		t.Fatal("a stored snapshot came back empty")
	}
	if got.GetMetadata().GetIndex() != 2 {
		t.Errorf("snapshot index = %d, want 2", got.GetMetadata().GetIndex())
	}
}

// Save writes a Ready's entries and hard state together, and both survive a
// reopen -- including a conflicting suffix it replaces with a shorter one.
func TestSaveWritesEntriesAndHardStateTogether(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(7)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)},
		ents([2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 1})); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(3), Commit: proto.Uint64(2)},
		ents([2]uint64{2, 2})); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	s2, err := db2.Storage(7)
	if err != nil {
		t.Fatal(err)
	}
	hs, _, err := s2.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if hs.GetTerm() != 2 || hs.GetVote() != 3 || hs.GetCommit() != 2 {
		t.Errorf("HardState after reopen = %+v, want term 2 vote 3 commit 2", hs)
	}
	if li, _ := s2.LastIndex(); li != 2 {
		t.Errorf("LastIndex after reopen = %d, want 2 (the stale index 3 must be gone)", li)
	}
	if term, err := s2.Term(2); err != nil || term != 2 {
		t.Errorf("Term(2) after reopen = %d, %v; want 2, nil", term, err)
	}
}

// A snapshot Ready -- snapshot, the entries after it and the hard state
// committing it -- is saved by one call and comes back whole.
func TestSaveWritesASnapshotReadyTogether(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(8)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)},
		ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	snap := &raftpb.Snapshot{
		Data: []byte("state"),
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(10), Term: proto.Uint64(4),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	if err := s.Save(snap, &raftpb.HardState{Term: proto.Uint64(4), Commit: proto.Uint64(11)},
		ents([2]uint64{11, 4})); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	s2, err := db2.Storage(8)
	if err != nil {
		t.Fatal(err)
	}
	hs, cs, err := s2.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if hs.GetCommit() != 11 || hs.GetTerm() != 4 {
		t.Errorf("HardState = %+v, want term 4 commit 11", hs)
	}
	if len(cs.GetVoters()) != 3 {
		t.Errorf("ConfState = %v, want the snapshot's three voters", cs)
	}
	if fi, _ := s2.FirstIndex(); fi != 11 {
		t.Errorf("FirstIndex = %d, want 11", fi)
	}
	if li, _ := s2.LastIndex(); li != 11 {
		t.Errorf("LastIndex = %d, want 11", li)
	}
	if _, err := s2.Entries(1, 3, 1<<20); !errors.Is(err, raft.ErrCompacted) {
		t.Errorf("Entries below the snapshot err = %v, want ErrCompacted", err)
	}
}

// ResetLog empties a log no hard state covers, and refuses one it does.
func TestResetLogOnlyEmptiesAnUncoveredLog(t *testing.T) {
	s, err := openTestDB(t).Storage(9)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetLog(); err != nil {
		t.Fatal(err)
	}
	if li, _ := s.LastIndex(); li != 0 {
		t.Fatalf("LastIndex after ResetLog = %d, want 0", li)
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)},
		ents([2]uint64{1, 1})); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetLog(); err == nil {
		t.Fatal("ResetLog emptied a log its hard state commits")
	}
}

// A snapshot replaces the WHOLE log. raft restores one only when its own
// entry at N disagrees with it, so everything above N is from a history the
// cluster abandoned; kept, raft would read it back as its own log and vote
// on its terms.
func TestASnapshotDiscardsTheStaleTailAboveIt(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(10)
	if err != nil {
		t.Fatal(err)
	}
	var tail [][2]uint64
	for i := uint64(1); i <= 15; i++ {
		tail = append(tail, [2]uint64{i, 1})
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(3)}, ents(tail...)); err != nil {
		t.Fatal(err)
	}
	snap := &raftpb.Snapshot{
		Data: []byte("state"),
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(10), Term: proto.Uint64(5),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	if err := s.Save(snap, &raftpb.HardState{Term: proto.Uint64(5), Commit: proto.Uint64(10)}, nil); err != nil {
		t.Fatal(err)
	}
	check := func(when string, s *Storage) {
		t.Helper()
		if li, _ := s.LastIndex(); li != 10 {
			t.Errorf("%s: LastIndex = %d, want 10 (the stale tail 11..15 must be gone)", when, li)
		}
		if _, err := s.Term(12); err == nil {
			t.Errorf("%s: Term(12) answered from the abandoned tail", when)
		}
	}
	check("before reopen", s)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	s2, err := db2.Storage(10)
	if err != nil {
		t.Fatal(err)
	}
	check("after reopen", s2)
}

// A stale tail too big to delete in the snapshot's own transaction is
// deleted first, top down in batches, and the snapshot then saved -- not
// refused, which the leader's retry of the same snapshot would meet again
// every time.
func TestASnapshotOverAStaleTailTooBigForOneTransactionIsSaved(t *testing.T) {
	db, err := openWith(t.TempDir(), func(o badger.Options) badger.Options {
		// About 1.6k operations per transaction.
		return o.WithMemTableSize(1 << 20).WithValueThreshold(1 << 10)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s, err := db.Storage(11)
	if err != nil {
		t.Fatal(err)
	}
	const tail = 5000
	var es [][2]uint64
	for i := uint64(1); i <= tail; i++ {
		es = append(es, [2]uint64{i, 1})
	}
	if err := s.Save(nil, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(3)}, ents(es...)); err != nil {
		t.Fatal(err)
	}
	snap := &raftpb.Snapshot{
		Data: []byte("state"),
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(10), Term: proto.Uint64(5),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	if err := s.Save(snap, &raftpb.HardState{Term: proto.Uint64(5), Commit: proto.Uint64(10)}, nil); err != nil {
		t.Fatalf("snapshot over a %d-entry stale tail: %v", tail-10, err)
	}
	if li, _ := s.LastIndex(); li != 10 {
		t.Errorf("LastIndex = %d, want 10", li)
	}
	if fi, _ := s.FirstIndex(); fi != 11 {
		t.Errorf("FirstIndex = %d, want 11", fi)
	}
	if hs, _, _ := s.InitialState(); hs.GetCommit() != 10 {
		t.Errorf("HardState commit = %d, want 10", hs.GetCommit())
	}
}

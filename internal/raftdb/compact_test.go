package raftdb

import (
	"errors"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestCompactDiscardsPrefixAndKeepsTheTerm(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents(
		[2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 2}, [2]uint64{4, 2}, [2]uint64{5, 3},
	)); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(3); err != nil {
		t.Fatal(err)
	}
	if fi, _ := s.FirstIndex(); fi != 4 {
		t.Errorf("FirstIndex after Compact(3) = %d, want 4", fi)
	}
	// raft matches a follower's log against Term(FirstIndex()-1); losing that
	// term forces a snapshot for every follower that is merely one entry behind.
	if term, err := s.Term(3); err != nil || term != 2 {
		t.Errorf("Term(3) after compaction = %d, %v; want 2, nil", term, err)
	}
	if _, err := s.Term(2); !errors.Is(err, raft.ErrCompacted) {
		t.Errorf("Term(2) err = %v, want ErrCompacted", err)
	}
	if _, err := s.Entries(2, 4, 1<<20); !errors.Is(err, raft.ErrCompacted) {
		t.Errorf("Entries(2,4) err = %v, want ErrCompacted", err)
	}
	got, err := s.Entries(4, 6, 1<<20)
	if err != nil || len(got) != 2 {
		t.Errorf("Entries(4,6) = %d entries, %v; want 2, nil", len(got), err)
	}
}

// Compaction beyond what has been applied would discard entries this node
// still needs to replay after a restart.
func TestCompactRefusesUnappliedAndOutOfRange(t *testing.T) {
	s, err := openTestDB(t).Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1}, [2]uint64{3, 1})); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(9); err == nil {
		t.Error("Compact past LastIndex was accepted")
	}
	if err := s.Compact(2); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(1); !errors.Is(err, raft.ErrCompacted) {
		t.Errorf("Compact(1) after Compact(2) = %v, want ErrCompacted", err)
	}
}

func mustSnapshot(t *testing.T, s *Storage, index uint64) {
	t.Helper()
	if _, err := s.CreateSnapshot(index, nil, []byte("state")); err != nil {
		t.Fatal(err)
	}
}

// Truncation past the newest snapshot leaves a follower behind it with
// nothing to catch up from, so GC stops there; without one it truncates
// nothing.
func TestGCNeverTruncatesPastTheSnapshot(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= 200; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: []byte{byte(i)}})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SetApplied(200); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ snap, first uint64 }{{0, 1}, {100, 101}, {190, 181}} {
		if c.snap > 0 {
			mustSnapshot(t, s, c.snap)
		}
		if err := db.gcOnce(GCConfig{KeepEntries: 20}); err != nil {
			t.Fatal(err)
		}
		if first, _ := s.FirstIndex(); first != c.first {
			t.Errorf("with a snapshot at %d, FirstIndex after GC = %d, want %d", c.snap, first, c.first)
		}
	}
}

// The GC loop is what keeps the log bounded in a running node.
func TestRunGCTruncatesToTheAppliedIndex(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= 200; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: []byte{byte(i)}})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SetApplied(150); err != nil {
		t.Fatal(err)
	}
	mustSnapshot(t, s, 150)
	if err := db.gcOnce(GCConfig{KeepEntries: 20}); err != nil {
		t.Fatal(err)
	}
	// Applied 150, keep the last 20 before it: truncate to 130.
	if fi, _ := s.FirstIndex(); fi != 131 {
		t.Errorf("FirstIndex after GC = %d, want 131", fi)
	}
	if li, _ := s.LastIndex(); li != 200 {
		t.Errorf("GC changed LastIndex to %d; it must only discard a prefix", li)
	}
}

// A group with nothing applied yet must not be truncated at all.
func TestRunGCLeavesUnappliedLogsAlone(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	if err := db.gcOnce(GCConfig{KeepEntries: 0}); err != nil {
		t.Fatal(err)
	}
	if fi, _ := s.FirstIndex(); fi != 1 {
		t.Errorf("FirstIndex = %d, want 1 — nothing is applied, nothing may be discarded", fi)
	}
}

// One group's Compact failure must not pin every other group's log: gcOnce
// keeps going past the failure (returning the first error) so a single
// persistently failing group cannot grow every log on the node unboundedly.
func TestGCOneGroupFailureDoesNotStopTheOthers(t *testing.T) {
	db := openTestDB(t)
	healthy, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= 200; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: []byte{byte(i)}})
	}
	if err := healthy.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := healthy.SetApplied(150); err != nil {
		t.Fatal(err)
	}
	mustSnapshot(t, healthy, 150)
	// The failing group reports applied far past its log: its Compact target
	// lands beyond LastIndex and fails, while the healthy group's target is
	// compactable.
	broken, err := db.Storage(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := broken.Append(ents([2]uint64{1, 1}, [2]uint64{2, 1})); err != nil {
		t.Fatal(err)
	}
	if err := broken.SetApplied(150); err != nil {
		t.Fatal(err)
	}
	broken.snap = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(150)}}

	if err := db.gcOnce(GCConfig{KeepEntries: 20}); err == nil {
		t.Fatal("gcOnce over a group compacting past LastIndex returned nil, want an error")
	}
	// The healthy group still had its pass despite the failure.
	if fi, _ := healthy.FirstIndex(); fi != 131 {
		t.Errorf("FirstIndex of the healthy group = %d, want 131 — the failing group stopped the pass", fi)
	}
}

// GC truncates to raftdb's applied index, but after a crash that index is an
// UPPER BOUND rather than what the state machine actually holds. kvdb runs
// with SyncWrites off — the Raft log is its durability — so a kill can lose
// data writes whose applied index raftdb has already fsynced.
// internal/cluster recovers by replaying from the honest index it reads back
// out of kvdb, so every entry above THAT index has to survive truncation.
//
// KeepEntries is the only slack standing between the two. Once the crash gap
// exceeds it, GC discards entries the node is about to replay and the node can
// no longer recover from its own log at all: it needs a snapshot, which is
// exactly what truncation was supposed to have left it able to avoid.
func TestGCKeepsEntriesARecoveringNodeMustReplay(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	const (
		lastIndex = 200
		// What raftdb fsynced before the kill.
		raftdbApplied = 200
		// What kvdb honestly holds, and therefore what cluster.Node passes as
		// GroupConfig.Applied on restart. The gap is the writes the crash took.
		honestApplied = 100
		// Far smaller than the gap, which is the whole point.
		keep = 20
	)
	var e []*raftpb.Entry
	for i := uint64(1); i <= lastIndex; i++ {
		e = append(e, &raftpb.Entry{
			Index: proto.Uint64(i), Term: proto.Uint64(1), Data: []byte{byte(i)},
		})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SetApplied(raftdbApplied); err != nil {
		t.Fatal(err)
	}
	mustSnapshot(t, s, raftdbApplied)

	if err := db.gcOnce(GCConfig{
		KeepEntries:  keep,
		AppliedFloor: func(uint64) uint64 { return honestApplied },
	}); err != nil {
		t.Fatal(err)
	}

	// The node restarts and raft replays from honestApplied+1.
	fi, _ := s.FirstIndex()
	if _, err := s.Entries(honestApplied+1, honestApplied+2, 1<<20); err != nil {
		t.Fatalf("entry %d was discarded by GC (FirstIndex is now %d): a node "+
			"recovering from kvdb's honest index %d must replay %d..%d and can "+
			"no longer do so from its own log: %v",
			honestApplied+1, fi, honestApplied, honestApplied+1, lastIndex, err)
	}
}

// seedGroup gives group a log of n one-term entries, all applied.
func seedGroup(t *testing.T, db *DB, group, n uint64) *Storage {
	t.Helper()
	s, err := db.Storage(group)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= n; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1)})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SetApplied(n); err != nil {
		t.Fatal(err)
	}
	return s
}

// The data store runs without fsync, so a floor is only durable once a sync
// that began after it was read has returned: SyncData runs after AppliedFloor
// and before any truncation, and a failed sync must truncate nothing.
func TestGCSyncsDataAfterReadingTheFloorAndBeforeTruncating(t *testing.T) {
	db := openTestDB(t)
	s := seedGroup(t, db, 1, 200)
	var order []string
	cfg := GCConfig{
		KeepEntries: 20,
		SyncData: func() error {
			order = append(order, "sync")
			if first, _ := s.FirstIndex(); first != 1 {
				t.Errorf("log truncated to %d before the sync", first)
			}
			return nil
		},
		AppliedFloor: func(uint64) uint64 {
			order = append(order, "floor")
			return 1000
		},
	}
	s.SetSnapshotBound(false)
	if err := db.gcOnce(cfg); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "floor" || order[1] != "sync" {
		t.Errorf("call order = %v, want floor, then sync", order)
	}
	if first, _ := s.FirstIndex(); first != 181 {
		t.Errorf("FirstIndex = %d, want 181", first)
	}

	s2 := seedGroup(t, db, 2, 200)
	s2.SetSnapshotBound(false)
	order = nil
	cfg.SyncData = func() error { order = append(order, "sync"); return errors.New("disk") }
	if err := db.gcOnce(cfg); err == nil {
		t.Error("gcOnce returned nil after a failed sync")
	}
	if first, _ := s2.FirstIndex(); first != 1 {
		t.Errorf("FirstIndex after a failed sync = %d, want 1", first)
	}
}

func TestTruncationIgnoresTheSnapshotWhenTheBoundIsOff(t *testing.T) {
	db := openTestDB(t)
	s := seedGroup(t, db, 1, 5000)
	s.SetSnapshotBound(false)
	if err := db.gcOnce(GCConfig{KeepEntries: 1024}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 5000-1024+1 {
		t.Errorf("FirstIndex with the bound off = %d, want %d", first, 5000-1024+1)
	}

	s2 := seedGroup(t, db, 2, 5000)
	mustSnapshot(t, s2, 100)
	if err := db.gcOnce(GCConfig{KeepEntries: 1024}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s2.FirstIndex(); first != 101 {
		t.Errorf("FirstIndex with the bound on = %d, want 101", first)
	}
}

func TestAPinHoldsTruncationWithoutTruncateUncovered(t *testing.T) {
	db := openTestDB(t)
	s := seedGroup(t, db, 1, 5000)
	s.SetSnapshotBound(false)
	s.PinLog(100)
	if err := db.gcOnce(GCConfig{KeepEntries: 1024}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 101 {
		t.Errorf("FirstIndex pinned at 100 = %d, want 101", first)
	}

	// The pin applies with the bound on as well.
	s2 := seedGroup(t, db, 2, 5000)
	mustSnapshot(t, s2, 4000)
	s2.PinLog(100)
	if err := db.gcOnce(GCConfig{KeepEntries: 1024}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s2.FirstIndex(); first != 101 {
		t.Errorf("FirstIndex pinned at 100 with a snapshot = %d, want 101", first)
	}
}

// raft asks for the term of the entry just below the log to check a append's
// match, so truncation must keep answering it.
func TestTheTermBeforeTheFirstIndexSurvivesTruncation(t *testing.T) {
	db := openTestDB(t)
	s := seedGroup(t, db, 1, 3000)
	s.SetSnapshotBound(false)
	if err := db.gcOnce(GCConfig{KeepEntries: 1024}); err != nil {
		t.Fatal(err)
	}
	first, _ := s.FirstIndex()
	if first <= 1 {
		t.Fatalf("nothing was truncated: first = %d", first)
	}
	term, err := s.Term(first - 1)
	if err != nil || term != 1 {
		t.Errorf("Term(%d) = %d, %v; want 1, nil", first-1, term, err)
	}
}

func TestSetSnapshotDataKeepsTheMetadata(t *testing.T) {
	db := openTestDB(t)
	s := seedGroup(t, db, 1, 50)
	want, err := s.CreateSnapshot(30, nil, []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetSnapshotData(nil); err != nil {
		t.Fatal(err)
	}
	got, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetData()) != 0 {
		t.Errorf("data = %q, want none", got.GetData())
	}
	if !proto.Equal(got.GetMetadata(), want.GetMetadata()) {
		t.Errorf("metadata = %v, want %v", got.GetMetadata(), want.GetMetadata())
	}
	if idx, size := s.SnapshotInfo(); idx != 30 || size != 0 {
		t.Errorf("SnapshotInfo = %d, %d; want 30, 0", idx, size)
	}
	if err := s.SetSnapshotData([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if _, size := s.SnapshotInfo(); size != 3 {
		t.Errorf("size = %d, want 3", size)
	}
}

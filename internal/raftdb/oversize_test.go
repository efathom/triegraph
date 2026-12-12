package raftdb

import (
	"bytes"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The payload of the newest snapshot is on disk and read when asked for,
// not held in memory for the life of the group.
func TestTheSnapshotPayloadIsNotKeptInMemory(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= 10; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1)})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 1<<20)
	if _, err := s.CreateSnapshot(5, nil, payload); err != nil {
		t.Fatal(err)
	}
	check := func(s *Storage, when string) {
		t.Helper()
		if n := len(s.snap.GetData()); n != 0 {
			t.Errorf("%s: %d bytes of payload held in memory", when, n)
		}
		if idx, size := s.SnapshotInfo(); idx != 5 || size != len(payload) {
			t.Errorf("%s: SnapshotInfo = %d, %d; want 5, %d", when, idx, size, len(payload))
		}
		snap, err := s.Snapshot()
		if err != nil || !bytes.Equal(snap.GetData(), payload) || snap.GetMetadata().GetIndex() != 5 {
			t.Errorf("%s: Snapshot() = index %d, %d bytes, %v", when, snap.GetMetadata().GetIndex(), len(snap.GetData()), err)
		}
	}
	check(s, "after CreateSnapshot")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if s, err = db.Storage(1); err != nil {
		t.Fatal(err)
	}
	check(s, "after a reopen")
}

// A group that cannot take a snapshot it can send has its log truncated as
// though it had none to keep: to KeepEntries below what it applied.
func TestGCTruncatesPastTheSnapshotWhenAskedTo(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var e []*raftpb.Entry
	for i := uint64(1); i <= 200; i++ {
		e = append(e, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1)})
	}
	if err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SetApplied(200); err != nil {
		t.Fatal(err)
	}
	mustSnapshot(t, s, 50)
	s.TruncateUncovered(true)
	s.PinLog(120) // a follower that has 120 and is still answering
	if err := db.gcOnce(GCConfig{KeepEntries: 20}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 121 {
		t.Errorf("FirstIndex after GC pinned at 120 = %d, want 121", first)
	}
	s.PinLog(^uint64(0))
	if err := db.gcOnce(GCConfig{KeepEntries: 20}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 181 {
		t.Errorf("FirstIndex after GC = %d, want 181", first)
	}
	s.TruncateUncovered(false)
	mustSnapshot(t, s, 190)
	if err := db.gcOnce(GCConfig{KeepEntries: 5}); err != nil {
		t.Fatal(err)
	}
	if first, _ := s.FirstIndex(); first != 191 {
		t.Errorf("FirstIndex after GC with a snapshot at 190 = %d, want 191", first)
	}
}

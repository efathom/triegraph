package raftx

import (
	"sync/atomic"
	"testing"

	"go.etcd.io/raft/v3"
)

// oversizeGroup is a one-voter group whose state machine cannot be dumped
// within the limit. dump says how it fails: true returns ErrSnapshotTooLarge,
// false returns a payload over the limit.
func oversizeGroup(t *testing.T, refuse bool) (*Group, Storage, *atomic.Int64) {
	t.Helper()
	sm := &counterSM{}
	var dumps atomic.Int64
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Peers: []raft.Peer{{ID: 1}}, TickMS: 1, Storage: st,
		Apply: sm.apply, Install: sm.install, SnapshotEntries: 64, MaxSnapshotBytes: 1024,
		Snapshot: func() (uint64, []byte, error) {
			dumps.Add(1)
			idx, _, _ := sm.snapshot()
			if refuse {
				return 0, nil, ErrSnapshotTooLarge
			}
			return idx, make([]byte, 2048), nil
		},
		Transport: &recordingTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	return g, st, &dumps
}

// A partition too big to send is not dumped again every SnapshotEntries:
// each attempt waits twice as long as the one before. It records no
// snapshot, and its group keeps running.
func TestAnOversizeDumpBacksOff(t *testing.T) {
	for _, refuse := range []bool{true, false} {
		g, st, dumps := oversizeGroup(t, refuse)
		propose(t, g, 64*40)
		// 64*40 entries at 64, 128, 256, ... from each attempt: 1+1+...
		// a handful, where a dump every 64 would be 40.
		if n := dumps.Load(); n == 0 || n > 6 {
			t.Errorf("refuse=%v: %d dumps over %d entries, want a few", refuse, n, 64*40)
		}
		if idx, size := st.SnapshotInfo(); idx != 0 || size != 0 {
			t.Errorf("refuse=%v: a snapshot at %d of %d bytes was recorded over a 1024-byte limit", refuse, idx, size)
		}
		if g.Err() != nil {
			t.Errorf("refuse=%v: the group stopped: %v", refuse, g.Err())
		}
	}
}

package raftx

import (
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"

	"triegraph/internal/raftdb"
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

// oversizeTrio is three groups on net, none able to take a snapshot it
// could send, each with a GC loop truncating its log to 16 entries behind
// what it applied.
func oversizeTrio(t *testing.T, net *memNet, hold time.Duration) (map[uint64]*Group, *Group) {
	t.Helper()
	net.groups = map[uint64]*Group{}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for id := uint64(1); id <= 3; id++ {
		sm := &counterSM{}
		db, st := openGroupStorage(t, t.TempDir())
		stop := make(chan struct{})
		go db.RunGC(stop, raftdb.GCConfig{Interval: 5 * time.Millisecond, KeepEntries: 16})
		t.Cleanup(func() { close(stop); _ = db.Close() })
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: id, Peers: peers, TickMS: 1, Storage: st,
			Apply: sm.apply, Install: sm.install, SnapshotEntries: 16, MaxSnapshotBytes: 1024,
			Snapshot:       func() (uint64, []byte, error) { return 0, nil, ErrSnapshotTooLarge },
			HoldLaggingFor: hold,
			Transport:      &memEnd{net: net, self: id},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(g.Stop)
		net.set(func() { net.groups[id] = g })
	}
	var leader *Group
	waitFor(t, "a leader", func() bool {
		l := net.groups[1].LeaderID()
		if l != 0 && net.groups[l].LeaderID() == l {
			leader = net.groups[l]
			return true
		}
		return false
	})
	return net.groups, leader
}

func follower(groups map[uint64]*Group, leader *Group) uint64 {
	for id := range groups {
		if groups[id] != leader {
			return id
		}
	}
	return 0
}

// A follower that is slow but answering is not truncated past by a
// partition that cannot send it a snapshot: when it speeds up again, the
// log still holds what it needs.
func TestASlowFollowerIsNotStrandedWithoutASnapshot(t *testing.T) {
	net := &memNet{isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{}, dropApp: map[uint64]bool{}}
	groups, leader := oversizeTrio(t, net, time.Minute)
	slow := follower(groups, leader)
	propose(t, leader, 50)
	net.set(func() { net.dropApp[slow] = true })
	propose(t, leader, 400)
	time.Sleep(100 * time.Millisecond) // several GC passes
	net.set(func() { net.dropApp[slow] = false })
	waitFor(t, "the slow follower to catch up", func() bool {
		return groups[slow].AppliedIndex() >= leader.AppliedIndex()
	})
}

// One that stops answering pins the log only for HoldLaggingFor.
func TestAGoneFollowerPinsTheLogForAWhileOnly(t *testing.T) {
	net := &memNet{isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{}, dropApp: map[uint64]bool{}}
	groups, leader := oversizeTrio(t, net, 300*time.Millisecond)
	gone := follower(groups, leader)
	propose(t, leader, 50)
	net.set(func() { net.isolated[gone] = true })
	propose(t, leader, 400)
	waitFor(t, "the leader's log to be truncated", func() bool {
		return leader.st.(interface{ LogSize() uint64 }).LogSize() < 100
	})
}

// A follower already behind the start of the log cannot be caught up, and
// must not stop truncation for as long as it answers: here, one back after
// HoldLaggingFor.
func TestAStrandedFollowerDoesNotPinTheLog(t *testing.T) {
	net := &memNet{isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{}, dropApp: map[uint64]bool{}}
	groups, leader := oversizeTrio(t, net, 300*time.Millisecond)
	gone := follower(groups, leader)
	size := func() uint64 { return leader.st.(interface{ LogSize() uint64 }).LogSize() }
	propose(t, leader, 50)
	net.set(func() { net.isolated[gone] = true })
	propose(t, leader, 400)
	waitFor(t, "the leader's log to be truncated", func() bool { return size() < 100 })
	net.set(func() { net.isolated[gone] = false })
	propose(t, leader, 600)
	waitFor(t, "the leader's log to be truncated with the stranded follower back", func() bool { return size() < 100 })
}

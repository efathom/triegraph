package raftx

import (
	"testing"
	"time"

	"go.etcd.io/raft/v3"

	"triegraph/internal/raftdb"
)

// holdTrio is three groups on net, each with a GC loop truncating its log
// to 16 entries behind what it applied, none with a snapshot that bounds
// the truncation. Each builds a copy when a follower needs one, and rig
// counts them.
func holdTrio(t *testing.T, net *memNet, hold time.Duration) (map[uint64]*Group, *Group, *copyRig) {
	t.Helper()
	net.groups = map[uint64]*Group{}
	rig := newCopyRig()
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for id := uint64(1); id <= 3; id++ {
		sm := &counterSM{}
		db, st := openGroupStorage(t, t.TempDir())
		stop := make(chan struct{})
		go db.RunGC(stop, raftdb.GCConfig{Interval: 5 * time.Millisecond, KeepEntries: 16})
		t.Cleanup(func() { close(stop); _ = db.Close() })
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: id, Peers: peers, TickMS: 1, Storage: st,
			Apply: sm.apply, Install: rig.installer(sm), OpenSnapshot: rig.openSnapshot(sm),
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
	return net.groups, leader, rig
}

func follower(groups map[uint64]*Group, leader *Group) uint64 {
	for id := range groups {
		if groups[id] != leader {
			return id
		}
	}
	return 0
}

func holdNet() *memNet {
	return &memNet{isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{}, dropApp: map[uint64]bool{}}
}

// A follower that is slow but answering is not truncated past by a group
// that would have to build a copy for it: when it speeds up again, the log
// still holds what it needs, and no copy is built.
func TestASlowFollowerStillHoldsTheLog(t *testing.T) {
	net := holdNet()
	groups, leader, rig := holdTrio(t, net, time.Minute)
	slow := follower(groups, leader)
	propose(t, leader, 50)
	net.set(func() { net.dropApp[slow] = true })
	propose(t, leader, 400)
	time.Sleep(100 * time.Millisecond) // several GC passes
	net.set(func() { net.dropApp[slow] = false })
	waitFor(t, "the slow follower to catch up", func() bool {
		return groups[slow].AppliedIndex() >= leader.AppliedIndex()
	})
	if n := rig.openCount(); n != 0 {
		t.Fatalf("%d copies built for a follower the log still held", n)
	}
}

// One that stops answering pins the log only for HoldLaggingFor.
func TestAGoneFollowerPinsTheLogForAWhileOnly(t *testing.T) {
	net := holdNet()
	groups, leader, _ := holdTrio(t, net, 300*time.Millisecond)
	gone := follower(groups, leader)
	propose(t, leader, 50)
	net.set(func() { net.isolated[gone] = true })
	propose(t, leader, 400)
	waitFor(t, "the leader's log to be truncated", func() bool {
		return leader.st.(interface{ LogSize() uint64 }).LogSize() < 100
	})
}

// A follower already behind the start of the log is not held for, and
// must not stop truncation for as long as it answers: here, one back after
// HoldLaggingFor. A group building copies catches it up with one, and then
// truncates as before.
func TestAStrandedFollowerDoesNotPinTheLog(t *testing.T) {
	net := holdNet()
	groups, leader, _ := holdTrio(t, net, 300*time.Millisecond)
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

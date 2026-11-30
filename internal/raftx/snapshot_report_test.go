package raftx

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// memNet delivers messages between in-process groups, asynchronously (a
// Send runs on the sender's loop goroutine and must not wait on the
// receiver's). It can cut one node off, and drop the next snapshot sent to
// it -- reporting the failure, as a real transport must.
type memNet struct {
	mu        sync.Mutex
	groups    map[uint64]*Group
	isolated  map[uint64]bool
	dropSnaps map[uint64]int // snapshots still to drop, per destination
	dropped   atomic.Int64
}

type memEnd struct {
	net  *memNet
	self uint64
	rep  atomic.Pointer[Reporter]
}

func (e *memEnd) SetReporter(r Reporter) { e.rep.Store(&r) }

func (e *memEnd) Send(msgs []*raftpb.Message) {
	n := e.net
	for _, m := range msgs {
		to := m.GetTo()
		n.mu.Lock()
		g, cut := n.groups[to], n.isolated[to] || n.isolated[e.self]
		snapDrop := m.GetType() == raftpb.MsgSnap && n.dropSnaps[to] > 0
		if snapDrop {
			n.dropSnaps[to]--
		}
		n.mu.Unlock()
		if g == nil || cut || snapDrop {
			if m.GetType() == raftpb.MsgSnap {
				n.dropped.Add(1)
				if r := e.rep.Load(); r != nil {
					(*r).ReportUnreachable(to)
					(*r).ReportSnapshotFailure(to)
				}
			}
			continue
		}
		go func(m *raftpb.Message) { _ = g.Step(m) }(m)
	}
}

// counterSM is a state machine that counts applied entries, snapshottable.
type counterSM struct {
	mu    sync.Mutex
	n     uint64
	index uint64
}

func (s *counterSM) apply(index uint64, _ []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
	s.index = index
	return nil
}

func (s *counterSM) snapshot() (uint64, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.index, binary.BigEndian.AppendUint64(nil, s.n), nil
}

func (s *counterSM) install(index uint64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n, s.index = binary.BigEndian.Uint64(data), index
	return nil
}

// A snapshot the transport could not deliver is reported, and raft sends
// another: without the report, the leader keeps the follower in
// StateSnapshot -- sending it nothing -- waiting for an acknowledgement of a
// snapshot that never arrived, and the follower never catches up.
func TestADroppedSnapshotIsReportedAndResent(t *testing.T) {
	net := &memNet{groups: map[uint64]*Group{}, isolated: map[uint64]bool{3: true}, dropSnaps: map[uint64]int{3: 1}}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	sms := map[uint64]*counterSM{}
	for id := uint64(1); id <= 3; id++ {
		sm := &counterSM{}
		sms[id] = sm
		// Durable storage, as a cluster has: it records the ConfState a
		// snapshot carries, without which a follower ignores the snapshot.
		db, st := openGroupStorage(t, t.TempDir())
		t.Cleanup(func() { _ = db.Close() })
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: id, Peers: peers, TickMS: 1, Storage: st,
			Apply: sm.apply, Snapshot: sm.snapshot, Install: sm.install, SnapshotEntries: 16,
			Transport: &memEnd{net: net, self: id},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(g.Stop)
		net.mu.Lock()
		net.groups[id] = g
		net.mu.Unlock()
	}
	var leader *Group
	waitFor(t, "a leader among the connected nodes", func() bool {
		l := net.groups[1].LeaderID()
		if (l == 1 || l == 2) && net.groups[l].LeaderID() == l {
			leader = net.groups[l]
			return true
		}
		return false
	})
	// Past several compactions while node 3 is cut off, so only a snapshot
	// can catch it up.
	for i := 0; i < 200; i++ {
		if err := leader.Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the leader to apply the writes", func() bool { return leader.AppliedIndex() >= 200 })

	net.mu.Lock()
	net.isolated[3] = false
	net.mu.Unlock()
	deadline := time.Now().Add(10 * time.Second)
	for net.groups[3].AppliedIndex() < leader.AppliedIndex() {
		if time.Now().After(deadline) {
			_ = leader.do(func(rn *raft.RawNode) error {
				t.Logf("leader progress for 3: %+v", rn.Status().Progress[3])
				return nil
			})
			t.Fatalf("node 3 stuck at applied %d, leader at %d, %d snapshots dropped",
				net.groups[3].AppliedIndex(), leader.AppliedIndex(), net.dropped.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if net.dropped.Load() == 0 {
		t.Fatal("no snapshot was dropped: the failure path went unexercised")
	}
}

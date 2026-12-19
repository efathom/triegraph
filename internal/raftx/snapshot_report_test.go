package raftx

import (
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/testkit"
)

// memNet delivers messages between in-process groups, asynchronously (a
// Send runs on the sender's loop goroutine and must not wait on the
// receiver's). It can cut a node off; drop the next snapshot to a node
// before sending it (reporting the failure, as a transport must); lose one
// after a "successful" send (reporting it sent, as a transport must, and
// then never delivering it); and hold a node's append responses back.
type memNet struct {
	mu        sync.Mutex
	groups    map[uint64]*Group
	isolated  map[uint64]bool
	dropSnaps map[uint64]int // snapshots to fail before sending, per destination
	lostSnaps map[uint64]int // snapshots to lose after a successful send
	// reportSent: report a snapshot that left this transport as sent
	// (SnapshotFinish), as the rpc transport does.
	reportSent bool
	holdFrom   map[uint64]bool // hold MsgAppResp from these nodes
	dropApp    map[uint64]bool // drop MsgApp to these nodes: slow, not gone
	held       []*raftpb.Message
	// sent, if set, sees every message a node hands the transport, before
	// any is cut off, dropped or held. It runs under mu, so it must not
	// touch the memNet (set, release, or any field).
	sent    func(m *raftpb.Message)
	dropped atomic.Int64
	lost    atomic.Int64
}

type memEnd struct {
	net  *memNet
	self uint64
	rep  atomic.Pointer[Reporter]
}

func (e *memEnd) SetReporter(r Reporter) { e.rep.Store(&r) }

func (e *memEnd) report(fn func(Reporter)) {
	if r := e.rep.Load(); r != nil {
		fn(*r)
	}
}

func (e *memEnd) Send(msgs []*raftpb.Message) {
	n := e.net
	for _, m := range msgs {
		to := m.GetTo()
		snap := m.GetType() == raftpb.MsgSnap
		n.mu.Lock()
		if n.sent != nil {
			n.sent(m)
		}
		g, cut := n.groups[to], n.isolated[to] || n.isolated[e.self]
		var drop, lose bool
		if snap && !cut {
			if drop = n.dropSnaps[to] > 0; drop {
				n.dropSnaps[to]--
			} else if lose = n.lostSnaps[to] > 0; lose {
				n.lostSnaps[to]--
			}
		}
		cut = cut || m.GetType() == raftpb.MsgApp && n.dropApp[to]
		hold := m.GetType() == raftpb.MsgAppResp && n.holdFrom[e.self] && !cut
		if hold {
			n.held = append(n.held, m)
		}
		reportSent := n.reportSent
		n.mu.Unlock()
		switch {
		case hold:
			continue
		case g == nil || cut || drop:
			if snap {
				n.dropped.Add(1)
				e.report(func(r Reporter) { r.ReportUnreachable(to); r.ReportSnapshotFailure(to) })
			}
			continue
		}
		if snap && reportSent {
			e.report(func(r Reporter) { r.ReportSnapshotFinish(to) })
		}
		if lose {
			n.lost.Add(1)
			continue
		}
		go func(m *raftpb.Message) { _ = g.Step(m) }(m)
	}
}

// release delivers the held responses and stops holding.
func (n *memNet) release() {
	n.mu.Lock()
	held := n.held
	n.held, n.holdFrom = nil, map[uint64]bool{}
	n.mu.Unlock()
	for _, m := range held {
		if g := n.groups[m.GetTo()]; g != nil {
			_ = g.Step(m)
		}
	}
}

func (n *memNet) set(fn func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	fn()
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

// startLagging brings up three groups on net with node 3 cut off, and
// writes past several compactions so that only a snapshot can catch node 3
// up. It returns the groups and the leader.
func startLagging(t *testing.T, net *memNet) (map[uint64]*Group, *Group) {
	t.Helper()
	net.groups, net.isolated = map[uint64]*Group{}, map[uint64]bool{3: true}
	if net.holdFrom == nil {
		net.holdFrom = map[uint64]bool{}
	}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for id := uint64(1); id <= 3; id++ {
		sm := &counterSM{}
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
		net.set(func() { net.groups[id] = g })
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
	propose(t, leader, 200)
	return net.groups, leader
}

// propose has the group apply n more entries.
//
// Proposals a leader accepted are lost when it loses an election before
// they commit: the new leader's log replaces its tail. With TickMS 1 a
// loaded -race runner elects anew in the middle of a batch (CI, PR #66:
// node 2 elected while node 1 held 64 accepted proposals, and the leader
// never applied the count). The entries are filler, so what did not apply
// is proposed again, through leader, which forwards to whichever node now
// leads.
func propose(t *testing.T, leader *Group, n int) {
	t.Helper()
	want := leader.AppliedIndex() + uint64(n)
	deadline := time.Now().Add(testkit.Scale(20 * time.Second))
	for left := n; ; {
		for i := 0; i < left; i++ {
			// Dropped: no leader to forward to, mid-election. Proposed
			// again on the next round.
			if err := leader.Propose([]byte{byte(i)}); err != nil && !errors.Is(err, raft.ErrProposalDropped) {
				t.Fatal(err)
			}
		}
		round := time.Now().Add(time.Second)
		for leader.AppliedIndex() < want && time.Now().Before(round) {
			time.Sleep(time.Millisecond)
		}
		applied := leader.AppliedIndex()
		if applied >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for the leader to apply the writes: applied %d, want %d", applied, want)
		}
		left = int(want - applied)
	}
}

// awaitCaughtUp waits for node 3 to apply everything the leader has, then
// for one more write to reach it: caught up AND replicating again.
func awaitCaughtUp(t *testing.T, net *memNet, groups map[uint64]*Group, leader *Group) {
	t.Helper()
	for round := 0; round < 2; round++ {
		deadline := time.Now().Add(testkit.Scale(20 * time.Second))
		for groups[3].AppliedIndex() < leader.AppliedIndex() {
			if time.Now().After(deadline) {
				_ = leader.do(func(rn *raft.RawNode) error {
					t.Logf("leader progress for 3: %+v", rn.Status().Progress[3])
					return nil
				})
				t.Fatalf("node 3 stuck at applied %d, leader at %d (%d snapshots dropped, %d lost after sending)",
					groups[3].AppliedIndex(), leader.AppliedIndex(), net.dropped.Load(), net.lost.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
		if round == 0 {
			propose(t, leader, 1)
		}
	}
}

// A snapshot the transport could not deliver is reported, and raft sends
// another: without the report, the leader keeps the follower in
// StateSnapshot -- sending it nothing -- waiting for an acknowledgement of a
// snapshot that never arrived, and the follower never catches up.
func TestADroppedSnapshotIsReportedAndResent(t *testing.T) {
	net := &memNet{dropSnaps: map[uint64]int{3: 1}}
	groups, leader := startLagging(t, net)
	net.set(func() { net.isolated[3] = false })
	awaitCaughtUp(t, net, groups, leader)
	if net.dropped.Load() == 0 {
		t.Fatal("no snapshot was dropped: the failure path went unexercised")
	}
}

// A snapshot the transport sent but the follower never received -- the
// peer died mid-transfer, the connection reset after the write returned --
// is recovered from because the transport reports it sent (SnapshotFinish)
// and raft probes the follower, which rejects the probe and is sent a fresh
// snapshot. Reported as nothing, the leader waits in StateSnapshot forever.
func TestASnapshotLostAfterItsSendIsRecovered(t *testing.T) {
	net := &memNet{lostSnaps: map[uint64]int{3: 1}, reportSent: true}
	groups, leader := startLagging(t, net)
	net.set(func() { net.isolated[3] = false })
	awaitCaughtUp(t, net, groups, leader)
	if net.lost.Load() == 0 {
		t.Fatal("no snapshot was lost after sending: the path went unexercised")
	}
}

// The follower installs the snapshot, but its acknowledgement reaches the
// leader only after the leader has compacted past the snapshot's index: the
// acknowledged index can no longer be caught up from the log. The
// acknowledgement must still report the install (reportAppliedSnapshot),
// so raft probes and sends a newer snapshot; otherwise the leader keeps the
// follower in StateSnapshot, sending it nothing, for good. The transport
// does not report sends here, so only that path can recover it.
func TestASnapshotOvertakenByCompactionBeforeItsAckIsResent(t *testing.T) {
	net := &memNet{holdFrom: map[uint64]bool{3: true}}
	groups, leader := startLagging(t, net)
	net.set(func() { net.isolated[3] = false })
	waitFor(t, "node 3 to install a snapshot", func() bool { return groups[3].AppliedIndex() > 16 })
	installed := groups[3].AppliedIndex()
	propose(t, leader, 64)
	waitFor(t, "the leader to compact past the installed snapshot", func() bool {
		first, err := leader.st.FirstIndex()
		return err == nil && first > installed+1
	})
	net.release()
	awaitCaughtUp(t, net, groups, leader)
}

// A group takes a snapshot every SnapshotEntries applied, however slowly
// they come and whatever has truncated its log meanwhile: the count is from
// the last snapshot, not from where the log starts. That is what bounds the
// log, since nothing is truncated that no snapshot covers.
func TestASlowGroupStillSnapshots(t *testing.T) {
	sm := &counterSM{}
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Peers: []raft.Peer{{ID: 1}}, TickMS: 1, Storage: st,
		Apply: sm.apply, Snapshot: sm.snapshot, Install: sm.install, SnapshotEntries: 64,
		Transport: &recordingTransport{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	snapIndex := func() uint64 {
		snap, err := st.Snapshot()
		if err != nil {
			return 0
		}
		return snap.GetMetadata().GetIndex()
	}
	for i := 0; i < 300; i++ {
		propose(t, g, 1)
		// One entry's grace: the snapshot is taken after the apply is seen.
		applied := g.AppliedIndex()
		if snap := snapIndex(); applied > snap+64+1 {
			t.Fatalf("applied %d and the newest snapshot is at %d", applied, snap)
		}
		if i >= 100 && i < 250 && applied > 16 { // a GC loop, keeping 16
			if err := st.Compact(applied - 16); err != nil && !errors.Is(err, raft.ErrCompacted) {
				t.Fatal(err)
			}
		}
	}
	first, _ := st.FirstIndex()
	last, _ := st.LastIndex()
	if last-first > 64+8+1 || first > snapIndex()+1 {
		t.Fatalf("the log holds [%d,%d] with a snapshot at %d", first, last, snapIndex())
	}
}

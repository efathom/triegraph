package raftx

import (
	"errors"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/raftdb"
	"triegraph/internal/testkit"
)

// forgetConfVers stops nodes and empties their stores' saved ConfVer, as a
// store written before it was kept holds.
func forgetConfVers(t *testing.T, nodes map[uint64]*copyNode) {
	t.Helper()
	for _, n := range nodes {
		cs := n.g.ConfState()
		n.g.Stop()
		if err := n.st.SetConfState(cs, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
}

// adoptAsLeader retries AdoptConfVer on g until it adopts: it may first
// have to commit an entry in its term and apply it.
func adoptAsLeader(t *testing.T, g *Group, v uint64) {
	t.Helper()
	testkit.WaitFor(t, 10*time.Second, func() bool {
		adopted, err := g.AdoptConfVer(v)
		if err != nil && !errors.Is(err, ErrAdoptLater) {
			t.Fatal(err)
		}
		return adopted
	}, "node %d to adopt conf_ver %d", g.cfg.Self, v)
}

// leadOn moves leadership to id and waits for it to hold.
func leadOn(t *testing.T, nodes map[uint64]*copyNode, id uint64) {
	t.Helper()
	testkit.WaitFor(t, 10*time.Second, func() bool {
		if nodes[id].g.LeaderID() == id {
			return true
		}
		if l := nodes[id].g.LeaderID(); l != 0 {
			_ = nodes[l].g.TransferLeader(id)
		}
		return false
	}, "node %d to lead", id)
}

// The reviewer's case. PD counts a conf change K that a lagging follower
// has not received. Were the follower to adopt PD's count, it would count
// K again when K arrived, and the replicas would disagree. Only a leader
// that has committed in its term and applied all of it adopts, so every
// replica ends at the same count however leadership moves.
func TestALaggingFollowerDoesNotCountAConfChangeTwice(t *testing.T) {
	net := newMemNet()
	rig := newCopyRig()
	stores := map[uint64]Storage{}
	for id := uint64(1); id <= 3; id++ {
		db, st := openGroupStorage(t, t.TempDir())
		t.Cleanup(func() { _ = db.Close() })
		stores[id] = st
	}
	nodes := map[uint64]*copyNode{}
	for id, st := range stores {
		nodes[id] = rig.startNodeOn(t, net, copyOpts{}, id, threePeers, st)
	}
	waitFor(t, "a leader", func() bool { l := nodes[1].g.LeaderID(); return l != 0 && nodes[l].g.LeaderID() == l })
	lead := nodes[1].g.LeaderID()
	propose(t, nodes[lead].g, 5)
	for id := range nodes {
		waitCaughtUp(t, nodes, lead, id)
	}
	const exact = 3 // three voters bootstrapped by three conf changes
	forgetConfVers(t, nodes)
	for id, st := range stores {
		nodes[id] = rig.startNodeOn(t, net, copyOpts{}, id, nil, st)
		if !nodes[id].g.ConfVerProvisional() {
			t.Fatalf("node %d started with no saved ConfVer and is not provisional", id)
		}
	}

	waitFor(t, "a leader", func() bool { l := nodes[1].g.LeaderID(); return l != 0 && nodes[l].g.LeaderID() == l })
	a := nodes[1].g.LeaderID()
	adoptAsLeader(t, nodes[a].g, exact)
	c := otherThan(nodes, a)
	var b uint64
	for id := range nodes {
		if id != a && id != c {
			b = id
		}
	}

	// K, while C hears nothing.
	net.set(func() { net.isolated[c] = true })
	typ, learner := raftpb.ConfChangeAddLearnerNode, uint64(4)
	if err := nodes[a].g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &learner}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "K applied on the leader", func() bool { return nodes[a].g.ConfVer() == exact+1 })
	pdCount := nodes[a].g.ConfVer() // what the leader reports to PD

	if adopted, err := nodes[c].g.AdoptConfVer(pdCount); adopted || !errors.Is(err, ErrAdoptLater) {
		t.Fatalf("the lagging follower's adopt = %v, %v; want ErrAdoptLater", adopted, err)
	}
	if adopted, err := nodes[b].g.AdoptConfVer(pdCount); adopted || !errors.Is(err, ErrAdoptLater) {
		t.Fatalf("a follower's adopt = %v, %v; want ErrAdoptLater", adopted, err)
	}
	net.set(func() { net.isolated[c] = false })
	waitCaughtUp(t, nodes, a, c)

	leadOn(t, nodes, c)
	adoptAsLeader(t, nodes[c].g, pdCount)
	leadOn(t, nodes, b)
	adoptAsLeader(t, nodes[b].g, pdCount)
	for id, n := range nodes {
		if got := n.g.ConfVer(); got != exact+1 || n.g.ConfVerProvisional() {
			t.Errorf("node %d: conf_ver %d (provisional %v), want %d", id, got, n.g.ConfVerProvisional(), exact+1)
		}
	}
}

// The provisional mark is durable, and a conf change applied while it is
// set does not clear it: only an adoption does.
func TestTheProvisionalFlagSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	var db *raftdb.DB
	// start reopens the raft store, so what is read back is what is on
	// disk, and starts the group on it.
	start := func(peers []raft.Peer) *Group {
		var st Storage
		db, st = openGroupStorage(t, dir)
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: 1, Peers: peers, Storage: st,
			Apply: func(uint64, []byte) error { return nil }, Transport: &recordingTransport{}, TickMS: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
		return g
	}
	stop := func(g *Group) {
		g.Stop()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	g := start([]raft.Peer{{ID: 1}})
	if g.ConfVerProvisional() {
		t.Fatal("a freshly bootstrapped group is provisional")
	}
	cs := g.ConfState()
	g.Stop()
	if err := g.st.SetConfState(cs, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	g = start(nil)
	if !g.ConfVerProvisional() {
		t.Fatal("a group with no saved ConfVer is not provisional")
	}
	typ, learner := raftpb.ConfChangeAddLearnerNode, uint64(2)
	if err := g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &learner}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the conf change applied", func() bool { return len(g.ConfState().GetLearners()) == 1 })
	stop(g)

	g = start(nil)
	if !g.ConfVerProvisional() {
		t.Fatal("the provisional mark did not survive a restart after a conf change")
	}
	adoptAsLeader(t, g, 7)
	stop(g)

	g = start(nil)
	defer stop(g)
	if g.ConfVerProvisional() || g.ConfVer() != 7 {
		t.Errorf("after adopting and a restart: conf_ver %d, provisional %v; want 7, exact", g.ConfVer(), g.ConfVerProvisional())
	}
}

// A provisional count is never spread: a learner a provisional leader
// fills by a copy gets no ConfVer with it, and marks its own provisional.
func TestALearnerFilledByAProvisionalLeaderIsProvisional(t *testing.T) {
	net := newMemNet()
	rig := newCopyRig()
	db, st := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	leader := rig.startNodeOn(t, net, copyOpts{}, 1, []raft.Peer{{ID: 1}}, st)
	waitFor(t, "leader elected", func() bool { return leader.g.LeaderID() == 1 })
	propose(t, leader.g, 5)
	forgetConfVers(t, map[uint64]*copyNode{1: leader})
	leader = rig.startNodeOn(t, net, copyOpts{}, 1, nil, st)
	waitFor(t, "leader elected", func() bool { return leader.g.LeaderID() == 1 })
	if !leader.g.ConfVerProvisional() {
		t.Fatal("the leader is not provisional")
	}

	ldb, lst := openGroupStorage(t, t.TempDir())
	t.Cleanup(func() { _ = ldb.Close() })
	learner := rig.startNodeOn(t, net, copyOpts{}, 2, nil, lst)
	typ, id := raftpb.ConfChangeAddLearnerNode, uint64(2)
	if err := leader.g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the learner filled by a copy", func() bool {
		return learner.g.installs.Load() > 0 && learner.g.AppliedIndex() >= leader.g.AppliedIndex()
	})
	if !learner.g.ConfVerProvisional() {
		t.Errorf("the learner took conf_ver %d from a provisional leader's copy as exact", learner.g.ConfVer())
	}
}

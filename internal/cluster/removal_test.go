package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// holdsData reports whether n holds any row of pid, and any raft state.
func holdsData(t *testing.T, n *Node, pid uint32) (rows, log bool) {
	t.Helper()
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, _, ok, err := x.FirstAndLastKeys(kv.PartitionPrefix(pid))
		rows = ok
		return err
	}); err != nil {
		t.Fatal(err)
	}
	log, err := n.raft.HoldsGroup(uint64(pid))
	if err != nil {
		t.Fatal(err)
	}
	return rows, log
}

// wantTombstone fails unless pid's record is a tombstone at confVer, pid
// is not running, and n holds none of its rows or raft log.
func wantTombstone(t *testing.T, n *Node, pid uint32, confVer uint64) {
	t.Helper()
	r, ok, err := n.replicaRecord(pid)
	if err != nil || !ok || r != (ReplicaRecord{State: ReplicaTombstone, ConfVer: confVer}) {
		t.Errorf("partition %d's record = %+v (present %v, %v), want a tombstone at conf_ver %d", pid, r, ok, err, confVer)
	}
	if slices.Contains(n.Partitions(), pid) {
		t.Errorf("partition %d still runs here", pid)
	}
	if rows, log := holdsData(t, n, pid); rows || log {
		t.Errorf("partition %d left rows (%v) or a raft log (%v) behind", pid, rows, log)
	}
}

// wantKept fails unless pid is still a normal replica here, running, with
// its rows and log.
func wantKept(t *testing.T, n *Node, pid uint32) {
	t.Helper()
	wantRecord(t, n, pid, ReplicaNormal)
	if !slices.Contains(n.Partitions(), pid) {
		t.Errorf("partition %d no longer runs here", pid)
	}
	if rows, log := holdsData(t, n, pid); !rows || !log {
		t.Errorf("partition %d lost its rows (held %v) or its raft log (held %v)", pid, rows, log)
	}
}

// staleMessage is what an old leader of pid might still send node to.
func staleMessage(to uint64) *raftpb.Message {
	typ, from, term, idx, logTerm, commit := raftpb.MessageType_MsgApp, uint64(1), uint64(99), uint64(1), uint64(1), uint64(5)
	return &raftpb.Message{Type: &typ, From: &from, To: &to, Term: &term, Index: &idx, LogTerm: &logTerm, Commit: &commit}
}

// openGroup opens nodes 1..size, every one a voter of partition 1 and
// keeping records, and waits for a leader all of them know.
func openGroup(t *testing.T, size int) (map[uint64]*Node, map[uint64]Config) {
	t.Helper()
	lis := map[uint64]net.Listener{}
	peers := map[uint64]string{}
	var voters []uint64
	for id := uint64(1); id <= uint64(size); id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[id], peers[id] = l, l.Addr().String()
		voters = append(voters, id)
	}
	nodes, cfgs := map[uint64]*Node{}, map[uint64]Config{}
	for _, id := range voters {
		cfg := Config{
			NodeID: id, Addr: peers[id], Listener: lis[id], Peers: peers,
			RaftDir: t.TempDir(), DataDir: t.TempDir(),
			Partitions:   map[uint32]Partition{1: {Voters: voters}},
			TickMS:       20,
			ManagedStore: StoreMode(false),
			LinksPD:      true,
		}
		n, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		cfg.Listener = nil
		nodes[id], cfgs[id] = n, cfg
	}
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		l := nodes[1].LeaderID(1)
		for _, n := range nodes {
			if n.LeaderID(1) != l {
				return false
			}
		}
		return l != 0
	}, "partition 1 to elect")
	return nodes, cfgs
}

// waitCaughtUp waits for every node to apply what the leader has.
func waitCaughtUp(t *testing.T, leader *Node, nodes map[uint64]*Node) {
	t.Helper()
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		la, err := leader.AppliedIndex(1)
		if err != nil {
			return false
		}
		for _, n := range nodes {
			if at, err := n.AppliedIndex(1); err != nil || at < la {
				return false
			}
		}
		return true
	}, "every replica to apply the leader's entries")
}

// removeReplica has leader remove target from partition 1 and returns the
// conf_ver it leaves the partition at.
func removeReplica(t *testing.T, leader *Node, target uint64) uint64 {
	t.Helper()
	cv, err := leader.ConfVer(1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
	defer cancel()
	if err := leader.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: 1, Target: target, ConfVer: cv,
	}); err != nil {
		t.Fatal(err)
	}
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		v, err := leader.ConfVer(1)
		return err == nil && v == cv+1
	}, "the leader to apply the removal")
	return cv + 1
}

// A replica that applies its own removal stops, leaves a tombstone at the
// removal's conf_ver, and drops its rows and raft log. A stale message
// from the old leader does not bring it back, nor does a CREATE_REPLICA
// below the removal's conf_ver; one at it does, as an empty placeholder.
func TestARemovedReplicaLeavesATombstoneAndNoData(t *testing.T) {
	nodes, _ := openGroup(t, 2)
	lead := nodes[1].LeaderID(1)
	leader, gone := nodes[lead], nodes[3-lead]
	goneID := 3 - lead
	seedVertices(t, leader, 1, 10, 11, 12)
	waitCaughtUp(t, leader, nodes)
	removedAt := removeReplica(t, leader, goneID)
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		r, ok, err := gone.replicaRecord(1)
		return err == nil && ok && r.State == ReplicaTombstone && !slices.Contains(gone.Partitions(), 1)
	}, "the removed replica to be tombstoned")
	// The drop follows the tombstone.
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		rows, log := holdsData(t, gone, 1)
		return !rows && !log
	}, "the removed replica's rows and log to be dropped")
	wantTombstone(t, gone, 1, removedAt)

	if err := gone.Deliver(1, staleMessage(goneID)); !errors.Is(err, ErrNotHosted) {
		t.Errorf("a stale message to the tombstoned replica: %v, want ErrNotHosted", err)
	}
	wantTombstone(t, gone, 1, removedAt)

	op := &rpc.Operator{
		Kind: rpc.Operator_CREATE_REPLICA, PartitionId: 1, Target: goneID,
		ConfVer: removedAt - 1, RangeLo: 0, RangeHi: 1000, Voters: []uint64{lead},
	}
	if err := gone.createReplica(op); err == nil || !strings.Contains(err.Error(), "was removed here") {
		t.Errorf("CREATE_REPLICA below the removal's conf_ver: %v, want refused", err)
	}
	op.ConfVer = removedAt
	if err := gone.createReplica(op); err != nil {
		t.Fatalf("CREATE_REPLICA at the removal's conf_ver: %v", err)
	}
	wantRecord(t, gone, 1, ReplicaPlaceholder)
	if !gone.isUnfilled(1) {
		t.Error("the re-added replica is not an empty placeholder")
	}
}

// missedNode is node 3 of partition 1's voters {1, 2, 3}, holding the
// rows the group wrote, alone: nodes 1 and 2 are closed, so it hears no
// leader, as a node that missed its removal does not. If remove, node 3
// is closed while the leader removes it, so its log never holds the
// removal. It returns node 3, its config, and the partition's conf_ver as
// the leader left it.
func missedNode(t *testing.T, remove bool) (*Node, Config, uint64) {
	t.Helper()
	nodes, cfgs := openGroup(t, 3)
	if l := nodes[1].LeaderID(1); l == 3 {
		cv, err := nodes[3].ConfVer(1)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(20*time.Second))
		defer cancel()
		if err := nodes[3].ApplyOperator(ctx, &rpc.Operator{
			Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: 1, Target: 1, ConfVer: cv,
		}); err != nil {
			t.Fatal(err)
		}
		testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
			l := nodes[1].LeaderID(1)
			return l != 0 && l != 3 && nodes[l].IsLeader(1)
		}, "leadership to leave node 3")
	}
	leader := nodes[nodes[1].LeaderID(1)]
	seedVertices(t, leader, 1, 10, 11, 12)
	waitCaughtUp(t, leader, nodes)
	if err := nodes[3].Close(); err != nil {
		t.Fatal(err)
	}
	confVer, err := leader.ConfVer(1)
	if err != nil {
		t.Fatal(err)
	}
	if remove {
		confVer = removeReplica(t, leader, 3)
	}
	for _, id := range []uint64{1, 2} {
		if err := nodes[id].Close(); err != nil {
			t.Fatal(err)
		}
	}
	n := openFor(t, cfgs[3])
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	if !isMember(g.ConfState(), 3) || g.ConfVerProvisional() {
		t.Fatalf("node 3 holds membership %v (provisional %v), want one with itself", g.ConfState(), g.ConfVerProvisional())
	}
	return n, cfgs[3], confVer
}

// pdShows bootstraps PD with stores 1-3 and the partitions given, then
// has each partition's leader report it as given.
func pdShows(t *testing.T, c *pd.Client, parts ...*rpc.PartitionMetaPb) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stores := map[uint64]*rpc.StorePb{}
	for id := uint64(1); id <= 3; id++ {
		stores[id] = &rpc.StorePb{Id: id, Addr: fmt.Sprintf("127.0.0.1:%d", id)}
	}
	if _, err := c.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{stores[1], stores[2], stores[3]}, Partitions: parts,
	}); err != nil {
		t.Fatal(err)
	}
	for _, p := range parts {
		if _, err := c.Heartbeat(ctx, &rpc.StoreHeartbeatRequest{
			Store: stores[p.GetLeader()], Partitions: []*rpc.PartitionMetaPb{p},
		}); err != nil {
			t.Fatal(err)
		}
	}
	d, err := c.RefreshDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range parts {
		if got, ok := d.Partitions[p.GetId()]; !ok || got.ConfVer != p.GetConfVer() {
			t.Fatalf("PD holds partition %d as %+v, want conf_ver %d", p.GetId(), got, p.GetConfVer())
		}
	}
}

// checkRemovalsOften runs checkRemovals more times than any strike count.
func checkRemovalsOften(t *testing.T, n *Node, c *pd.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range removalStrikes + 2 {
		n.checkRemovals(ctx, c)
	}
}

// Node 3 is down while it is removed (conf_ver 5 -> 6), so its log never
// holds the removal. Restarted, it learns it from PD, which shows the
// partition at conf_ver 6 without it, and drops the replica.
func TestARemovalMissedWhileDownIsAppliedFromPD(t *testing.T) {
	n, _, removedAt := missedNode(t, true)
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	if cv := g.ConfVer(); cv != removedAt-1 {
		t.Fatalf("node 3 is at conf_ver %d, want %d: the removal's own", cv, removedAt-1)
	}
	c := startTestPD(t)
	pdShows(t, c, &rpc.PartitionMetaPb{Id: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: removedAt})
	checkRemovalsOften(t, n, c)
	wantTombstone(t, n, 1, removedAt)
}

// Anything short of PD showing the partition at a higher conf_ver without
// this node drops nothing: the same conf_ver (a lagging PD), a lower one,
// a partition PD does not know, or a PD that does not answer.
func TestStaleOrEqualConfVerDropsNothing(t *testing.T) {
	without := func(confVer uint64) *rpc.PartitionMetaPb {
		return &rpc.PartitionMetaPb{Id: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: confVer}
	}
	for _, tc := range []struct {
		name string
		pd   func(t *testing.T, local uint64) *pd.Client
	}{
		{"equal conf_ver", func(t *testing.T, local uint64) *pd.Client {
			c := startTestPD(t)
			pdShows(t, c, without(local))
			return c
		}},
		{"lower conf_ver", func(t *testing.T, local uint64) *pd.Client {
			c := startTestPD(t)
			pdShows(t, c, without(local-1))
			return c
		}},
		{"unknown to PD", func(t *testing.T, _ uint64) *pd.Client {
			c := startTestPD(t)
			pdShows(t, c, &rpc.PartitionMetaPb{Id: 9, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 9})
			return c
		}},
		{"PD error", func(t *testing.T, _ uint64) *pd.Client { return unreachableClient(t) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, _, local := missedNode(t, false)
			c := tc.pd(t, local)
			checkRemovalsOften(t, n, c)
			wantKept(t, n, 1)
		})
	}
}

// A crash between the tombstone and the drop leaves a tombstone over the
// replica's rows and log. Reopened, the partition is not started and the
// leftovers are dropped.
func TestACrashBetweenTombstoneAndDropDoesNotResurrect(t *testing.T) {
	n, cfg, removedAt := missedNode(t, true)
	crash := errors.New("crashed after the tombstone")
	n.removalTombstonedHook = func(uint32) error { return crash }
	if err := n.dropRemoved(1, removedAt); !errors.Is(err, crash) {
		t.Fatalf("dropRemoved with a crash after the tombstone: %v", err)
	}
	if rows, log := holdsData(t, n, 1); !rows || !log {
		t.Fatalf("the crash left no rows (%v) or no log (%v); the test proves nothing", rows, log)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openFor(t, cfg)
	wantTombstone(t, n, 1, removedAt)
	if err := n.Deliver(1, staleMessage(3)); !errors.Is(err, ErrNotHosted) {
		t.Errorf("a stale message to the tombstoned replica: %v, want ErrNotHosted", err)
	}
	wantTombstone(t, n, 1, removedAt)
}

// A placeholder PD's membership leaves out, at a conf_ver past the one it
// was ordered at, is an abandoned add: it is dropped, and leaves nothing.
// At the same conf_ver it is an add still under way, and is kept.
func TestAPlaceholderPDHasMovedPastIsDropped(t *testing.T) {
	for _, tc := range []struct {
		pdAt uint64
		drop bool
	}{{5, false}, {6, true}} {
		n, _ := placeholderNode(t)
		if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
			t.Fatal(err)
		}
		c := startTestPD(t)
		pdShows(t, c, &rpc.PartitionMetaPb{Id: 2, Voters: []uint64{2, 3}, Leader: 2, ConfVer: tc.pdAt})
		checkRemovalsOften(t, n, c)
		if tc.drop {
			wantNoRecord(t, n, 2)
		} else {
			wantRecord(t, n, 2, ReplicaPlaceholder)
		}
	}
}

// A removal the group applies as it starts -- replayed, before startGroup
// has made it one of the node's groups -- wipes nothing under the
// starting group: it waits, and is carried out once the group runs.
func TestARemovalReplayedAsTheGroupStartsWaitsForIt(t *testing.T) {
	n, _, removedAt := missedNode(t, true)
	n.stopGroup(1)
	// What OnConfChange does on a replay, before the group is registered.
	n.dropRemovedLater(1, removedAt)
	wantRecord(t, n, 1, ReplicaNormal)
	if rows, log := holdsData(t, n, 1); !rows || !log {
		t.Fatalf("a removal applied before the group was registered wiped it: rows %v, log %v", rows, log)
	}
	if err := n.startGroup(1, Partition{}); err != nil {
		t.Fatal(err)
	}
	testkit.WaitFor(t, testkit.Scale(10*time.Second), func() bool {
		r, ok, err := n.replicaRecord(1)
		return err == nil && ok && r.State == ReplicaTombstone && !slices.Contains(n.Partitions(), 1)
	}, "the waiting removal to be carried out")
	testkit.WaitFor(t, testkit.Scale(10*time.Second), func() bool {
		rows, log := holdsData(t, n, 1)
		return !rows && !log
	}, "the removed replica's rows and log to be dropped")
	wantTombstone(t, n, 1, removedAt)
}

// A tombstone for a removal the group applied itself carries the higher
// of the group's conf_ver and the one PD last reported for the partition:
// the group's may be short (a provisional count), and an order below
// what PD has seen is stale.
func TestATombstoneTakesPDsHigherConfVer(t *testing.T) {
	n, _, removedAt := missedNode(t, true)
	c := startTestPD(t)
	pdShows(t, c, &rpc.PartitionMetaPb{Id: 1, Voters: []uint64{1, 2}, Leader: 1, ConfVer: removedAt + 3})
	n.pd.Store(c)
	// What OnConfChange does on applying the removal at removedAt.
	n.dropRemovedLater(1, removedAt)
	testkit.WaitFor(t, testkit.Scale(10*time.Second), func() bool {
		rows, log := holdsData(t, n, 1)
		return !rows && !log
	}, "the removed replica to be dropped")
	wantTombstone(t, n, 1, removedAt+3)
}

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
	// The rows go before the drop finishes; until it does, a CREATE_REPLICA
	// is refused as racing it.
	testkit.WaitFor(t, testkit.Scale(20*time.Second), func() bool {
		gone.placeMu.Lock()
		defer gone.placeMu.Unlock()
		return !gone.dropping[1]
	}, "the drop to finish")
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

// A donor left here by an acceptor replica that stopped short of
// absorbing it is kept while PD's directory is older than the removal it
// was left at, and retired at the first check after the directory proves
// the merge: the acceptor at the removal's conf_ver or past it, covering
// the donor's range, and the donor no longer listed.
func TestALeftoverDonorIsRetiredOnceTheDirectoryProvesTheMerge(t *testing.T) {
	nodes, _ := openGroup(t, 1)
	n := nodes[1]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Partition 1 plays the donor: [50,100), left by acceptor 7 removed
	// at conf_ver 5.
	if err := n.SetRange(ctx, 1, kv.VIDRange{Lo: 50, Hi: 100}); err != nil {
		t.Fatal(err)
	}
	// Acceptor 7's replica here was removed at conf_ver 5.
	if err := n.writeMeta([]kv.Op{
		leftoverDonorOp(1, 7, 5), replicaOp(7, ReplicaRecord{State: ReplicaTombstone, ConfVer: 5}),
	}); err != nil {
		t.Fatal(err)
	}
	marked := func() bool {
		ms, err := n.leftoverDonors()
		if err != nil {
			t.Fatal(err)
		}
		return len(ms) == 1 && ms[0] == leftoverMark{donor: 1, acceptor: 7, confVer: 5}
	}
	if !marked() {
		t.Fatal("the mark was not read back")
	}

	c := startTestPD(t)
	acceptor := func(confVer uint64) *rpc.PartitionMetaPb {
		return &rpc.PartitionMetaPb{Id: 7, Voters: []uint64{2, 3}, Leader: 2, ConfVer: confVer,
			RangeLo: 0, RangeHi: ^uint64(0)}
	}
	// Stale: the directory has the acceptor at conf_ver 4, below the
	// removal's.
	pdShows(t, c, acceptor(4))
	checkRemovalsOften(t, n, c)
	wantKept(t, n, 1)
	wantRecord(t, n, 1, ReplicaNormal)
	if !marked() {
		t.Fatal("the mark is gone while the donor is kept")
	}

	// Fresh: the acceptor's leader reports conf_ver 5.
	if _, err := c.Heartbeat(ctx, &rpc.StoreHeartbeatRequest{
		Store:      &rpc.StorePb{Id: 2, Addr: "127.0.0.1:2"},
		Partitions: []*rpc.PartitionMetaPb{acceptor(5)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RefreshDirectory(ctx); err != nil {
		t.Fatal(err)
	}
	n.checkRemovals(ctx, c)
	wantRecord(t, n, 1, ReplicaTombstone)
	if retired, err := n.isRetired(1); err != nil || !retired {
		t.Errorf("the donor is not retired (%v, %v)", retired, err)
	}
	if n.Hosts(1) {
		t.Error("the donor's group still runs")
	}
	if rows, log := holdsData(t, n, 1); rows || log {
		t.Errorf("the donor left rows (%v) or a raft log (%v)", rows, log)
	}
	if ms, err := n.leftoverDonors(); err != nil || len(ms) != 0 {
		t.Errorf("marks after the retirement: %v (%v), want none", ms, err)
	}
}

// An acceptor replica waits for a donor that is not running yet only if
// the donor will start and is behind the seal: a donor this node holds no
// record of, or holds as a tombstone, never starts, so is not waited for.
func TestAnAcceptorWaitsOnlyForADonorThatWillStart(t *testing.T) {
	nodes, _ := openGroup(t, 1)
	n := nodes[1]
	write := func(ops ...kv.Op) {
		t.Helper()
		if err := n.writeMeta(ops); err != nil {
			t.Fatal(err)
		}
	}
	r := kv.VIDRange{Lo: 50, Hi: 100}
	quick := func(name string, from uint32) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := time.Now()
		g, err := n.donorGroup(ctx, from, 10)
		if err != nil || g != nil || time.Since(start) > 5*time.Second {
			t.Errorf("%s: donorGroup = %v, %v after %v, want nothing to wait for at once", name, g, err, time.Since(start))
		}
	}
	// A range record, and no replica record.
	write(rangeOp(8, r, 1))
	quick("no record", 8)
	// A range record under a tombstone.
	write(rangeOp(9, r, 1), replicaOp(9, ReplicaRecord{State: ReplicaTombstone, ConfVer: 3}))
	quick("tombstone", 9)
	// A normal record, a range record, behind the seal: waited for.
	write(rangeOp(10, r, 1), replicaOp(10, ReplicaRecord{State: ReplicaNormal, ConfVer: 3}))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if g, err := n.donorGroup(ctx, 10, 10); err == nil || g != nil {
		t.Errorf("a donor that will start, behind the seal: donorGroup = %v, %v, want the wait to run out", g, err)
	}
}

// donorHere makes partition 1 of a one-node group the donor [50,100) of a
// merge into partition 7, marked as left behind at conf_ver 5, with
// acceptor 7's record here as given.
func donorHere(t *testing.T, acceptor ReplicaRecord) *Node {
	t.Helper()
	nodes, _ := openGroup(t, 1)
	n := nodes[1]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.SetRange(ctx, 1, kv.VIDRange{Lo: 50, Hi: 100}); err != nil {
		t.Fatal(err)
	}
	ops := []kv.Op{leftoverDonorOp(1, 7, 5)}
	if acceptor.State != 0 {
		ops = append(ops, replicaOp(7, acceptor))
	}
	if err := n.writeMeta(ops); err != nil {
		t.Fatal(err)
	}
	return n
}

// provingDirectory is a directory that proves the merge of [50,100) into
// partition 7 at conf_ver 6.
func provingDirectory() *pd.Directory {
	d := pd.NewDirectory()
	d.Partitions[7] = pd.PartitionMeta{ID: 7, Voters: []uint64{2, 3}, Leader: 2, ConfVer: 6,
		Range: kv.VIDRange{Lo: 0, Hi: ^uint64(0)}}
	return d
}

func wantNoMarks(t *testing.T, n *Node) {
	t.Helper()
	if ms, err := n.leftoverDonors(); err != nil || len(ms) != 0 {
		t.Errorf("marks = %v (%v), want none", ms, err)
	}
}

// A mark is acted on only for the acceptor replica that stopped. Running
// here again, the acceptor may yet absorb the donor for real -- a later
// merge of it -- so even a directory that proves the merge retires
// nothing: the mark is moot, and the donor kept.
func TestAMarkForAnAcceptorHeldHereAgainKeepsTheDonor(t *testing.T) {
	n := donorHere(t, ReplicaRecord{State: ReplicaNormal, ConfVer: 6})
	marks, err := n.leftoverDonors()
	if err != nil {
		t.Fatal(err)
	}
	n.retireLeftoverDonors(marks, provingDirectory())
	wantKept(t, n, 1)
	wantRecord(t, n, 1, ReplicaNormal)
	if retired, err := n.isRetired(1); err != nil || retired {
		t.Errorf("the donor is retired (%v, %v)", retired, err)
	}
	wantNoMarks(t, n)
}

// A mark whose acceptor record here is no tombstone at or past its
// conf_ver is not the earlier replica's: a CREATE_REPLICA of the acceptor
// clears it as moot, in the placeholder's own batch, and keeps the donor.
func TestACreateReplicaClearsAMootMark(t *testing.T) {
	n := donorHere(t, ReplicaRecord{State: ReplicaTombstone, ConfVer: 4})
	if err := n.createReplica(createOp(7, 6, 0, 50)); err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 7, ReplicaPlaceholder)
	wantNoMarks(t, n)
	wantKept(t, n, 1)
}

// A remove-then-re-add of a stuck acceptor whose drop found the merge
// unproven: the re-add's CREATE_REPLICA keeps the mark and is refused, the
// donor overlapping it. Once the directory proves the merge, the next
// check retires the donor, and the order, sent again, is carried out.
func TestACreateReplicaWaitsForAnUnprovenLeftoverDonor(t *testing.T) {
	n := donorHere(t, ReplicaRecord{State: ReplicaTombstone, ConfVer: 5})
	if err := n.createReplica(createOp(7, 6, 0, 100)); err == nil {
		t.Fatal("CREATE_REPLICA over an unproven leftover donor was carried out")
	}
	wantKept(t, n, 1)
	marks, err := n.leftoverDonors()
	if err != nil || len(marks) != 1 {
		t.Fatalf("marks after the refusal = %v (%v), want the one", marks, err)
	}
	n.retireLeftoverDonors(marks, provingDirectory())
	wantRecord(t, n, 1, ReplicaTombstone)
	if err := n.createReplica(createOp(7, 6, 0, 100)); err != nil {
		t.Fatalf("CREATE_REPLICA once the donor is retired: %v", err)
	}
	wantRecord(t, n, 7, ReplicaPlaceholder)
	wantNoMarks(t, n)
}

// When PD's directory already proves the merge at CREATE_REPLICA, the
// donor is retired in the placeholder's own batch.
func TestACreateReplicaRetiresAProvenLeftoverDonor(t *testing.T) {
	n := donorHere(t, ReplicaRecord{State: ReplicaTombstone, ConfVer: 5})
	c := startTestPD(t)
	pdShows(t, c, &rpc.PartitionMetaPb{Id: 7, Voters: []uint64{2, 3}, Leader: 2, ConfVer: 6,
		RangeLo: 0, RangeHi: ^uint64(0)})
	n.pd.Store(c)
	if err := n.createReplica(createOp(7, 6, 0, 100)); err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 7, ReplicaPlaceholder)
	wantRecord(t, n, 1, ReplicaTombstone)
	if retired, err := n.isRetired(1); err != nil || !retired {
		t.Errorf("the donor is not retired (%v, %v)", retired, err)
	}
	if n.Hosts(1) {
		t.Error("the donor's group still runs")
	}
	if rows, log := holdsData(t, n, 1); rows || log {
		t.Errorf("the donor left rows (%v) or a raft log (%v)", rows, log)
	}
	wantNoMarks(t, n)
}

// An acceptor replica that stops short of absorbing its donor marks the
// donor as it stops. A drop of it whose batch fails decides nothing: the
// acceptor runs again, the mark stays, and the donor is kept. The drop
// done, the mark is still the donor's, and a directory proving the merge
// retires it.
func TestAFailedDropOfAStuckAcceptorKeepsItAndItsDonor(t *testing.T) {
	nodes, _ := openGroup(t, 1)
	n := nodes[1]
	n.cfg.MergeDonorWait = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	testkit.WaitFor(t, 10*time.Second, func() bool { return n.LeaderID(2) != 0 }, "partition 2 to lead")
	seal, err := n.SealForTest(ctx, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	// A seal the donor never reaches: the acceptor's wait runs out.
	pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
	_ = n.ProposeMergeForTest(pctx, 1, 2, seal+1000)
	pcancel()
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	testkit.WaitFor(t, 10*time.Second, func() bool {
		_, stuck := stuckDonorOf(g, 1)
		return stuck
	}, "partition 1 to stop on its donor")
	cv := g.ConfVer()
	wantMark := func() {
		t.Helper()
		ms, err := n.leftoverDonors()
		if err != nil || len(ms) != 1 || ms[0].donor != 2 || ms[0].acceptor != 1 {
			t.Fatalf("marks = %v (%v), want donor 2 left by partition 1", ms, err)
		}
	}
	wantMark()

	n.removalBatchHook = func(uint32) error { return errors.New("the batch failed") }
	if err := n.dropRemoved(1, cv+1); err == nil {
		t.Fatal("dropRemoved with a failed batch succeeded")
	}
	n.removalBatchHook = nil
	if !n.Hosts(1) {
		t.Error("the acceptor does not run again after the failed drop")
	}
	wantRecord(t, n, 1, ReplicaNormal)
	wantKept(t, n, 2)
	wantMark()

	// No PD: nothing proves the merge, so the drop leaves the mark.
	if err := n.dropRemoved(1, cv+1); err != nil {
		t.Fatal(err)
	}
	wantTombstone(t, n, 1, cv+1)
	wantKept(t, n, 2)
	wantMark()

	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{2}, Leader: 2, ConfVer: cv + 1,
		Range: kv.VIDRange{Lo: 0, Hi: ^uint64(0)}}
	marks, err := n.leftoverDonors()
	if err != nil {
		t.Fatal(err)
	}
	n.retireLeftoverDonors(marks, d)
	wantRecord(t, n, 2, ReplicaTombstone)
	if n.Hosts(2) {
		t.Error("the donor's group still runs")
	}
	wantNoMarks(t, n)
}

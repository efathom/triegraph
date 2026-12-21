package cluster

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// createOp is PD's CREATE_REPLICA of pid on node 1, over [lo, hi).
func createOp(pid uint32, confVer, lo, hi uint64) *rpc.Operator {
	return &rpc.Operator{
		Kind: rpc.Operator_CREATE_REPLICA, PartitionId: pid, Target: 1,
		ConfVer: confVer, RangeLo: lo, RangeHi: hi, Voters: []uint64{2, 3, 4},
	}
}

// placeholderNode is node 1 hosting partition 1 over [0, 100), keeping
// records.
func placeholderNode(t *testing.T) (*Node, Config) {
	t.Helper()
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	n := openFor(t, cfg)
	if err := n.data.ApplyOps([]kv.Op{rangeOp(1, kv.VIDRange{Lo: 0, Hi: 100}, 0)}); err != nil {
		t.Fatal(err)
	}
	return n, cfg
}

// wantNoRecord fails if pid has a record or a running group.
func wantNoRecord(t *testing.T, n *Node, pid uint32) {
	t.Helper()
	if r, ok, err := n.replicaRecord(pid); err != nil || ok {
		t.Errorf("partition %d has record %+v (%v), want none", pid, r, err)
	}
	if slices.Contains(n.Partitions(), pid) {
		t.Errorf("partition %d runs here, want not", pid)
	}
}

// A placeholder whose range overlaps a partition this store holds, as a
// normal replica or as another placeholder, is refused and not created.
func TestCreateReplicaRefusesAnOverlap(t *testing.T) {
	n, _ := placeholderNode(t)
	err := n.createReplica(createOp(2, 1, 50, 150))
	if err == nil || !strings.Contains(err.Error(), "partition 2 overlaps partition 1 held here") {
		t.Fatalf("CREATE_REPLICA over partition 1's range: %v", err)
	}
	wantNoRecord(t, n, 2)

	if err := n.createReplica(createOp(3, 1, 200, 300)); err != nil {
		t.Fatal(err)
	}
	err = n.createReplica(createOp(4, 1, 250, 350))
	if err == nil || !strings.Contains(err.Error(), "partition 4 overlaps partition 3 held here") {
		t.Fatalf("CREATE_REPLICA over placeholder 3's range: %v", err)
	}
	wantNoRecord(t, n, 4)
	// Adjacent is not overlapping.
	if err := n.createReplica(createOp(5, 1, 300, 400)); err != nil {
		t.Errorf("CREATE_REPLICA next to placeholder 3: %v", err)
	}
}

// A stale order cannot bring back a replica removed here: one at or below
// the tombstone's conf_ver is refused, one at it is carried out.
func TestCreateReplicaRefusesBelowATombstone(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.putReplicaRecord(2, ReplicaRecord{State: ReplicaTombstone, ConfVer: 5}); err != nil {
		t.Fatal(err)
	}
	err := n.createReplica(createOp(2, 4, 200, 300))
	if err == nil || !strings.Contains(err.Error(), "partition 2 was removed here at conf_ver 5") {
		t.Fatalf("CREATE_REPLICA at conf_ver 4 below the tombstone: %v", err)
	}
	wantRecord(t, n, 2, ReplicaTombstone)
	// At the tombstone's own conf_ver the order was planned after the
	// removal, which raised it: PD saw the removal.
	if err := n.createReplica(createOp(2, 5, 200, 300)); err != nil {
		t.Fatalf("CREATE_REPLICA at the tombstone's conf_ver: %v", err)
	}
	wantRecord(t, n, 2, ReplicaPlaceholder)
	if !slices.Contains(n.Partitions(), 2) {
		t.Error("partition 2's placeholder does not run")
	}
}

// A repeated order is a no-op: the placeholder, and its record, stay as
// the first one made them.
func TestCreateReplicaIsIdempotent(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	g, err := n.group(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.createReplica(createOp(2, 4, 200, 300)); err != nil {
		t.Fatalf("repeated CREATE_REPLICA: %v", err)
	}
	r, _, err := n.replicaRecord(2)
	if err != nil || r.State != ReplicaPlaceholder || r.ConfVer != 3 {
		t.Errorf("record after the repeat = %+v (%v), want the first placeholder at conf_ver 3", r, err)
	}
	if again, err := n.group(2); err != nil || again != g {
		t.Errorf("the repeat replaced the group (%v)", err)
	}
	// A normal replica held below the order's conf_ver is an old one the
	// order would replace, not the order done: refused, and kept
	// (TestCreateReplicaRefusesOverAReplicaItWouldReplace has the no-op).
	if err := n.createReplica(createOp(1, 9, 0, 100)); !errors.Is(err, ErrReplicaToReplace) {
		t.Errorf("CREATE_REPLICA of a partition held below the order: %v, want ErrReplicaToReplace", err)
	}
	wantRecord(t, n, 1, ReplicaNormal)
}

// A placeholder is kept by its record: a restart starts it again, still
// empty, and the heartbeat says so.
func TestAPlaceholderSurvivesARestart(t *testing.T) {
	n, cfg := placeholderNode(t)
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openFor(t, cfg)
	wantRecord(t, n, 2, ReplicaPlaceholder)
	if !slices.Contains(n.Partitions(), 2) {
		t.Fatal("the placeholder was not started again")
	}
	got := map[uint32]bool{}
	for _, p := range n.heartbeatRequest().GetPartitions() {
		got[p.GetId()] = p.GetPlaceholder()
	}
	if want := map[uint32]bool{1: false, 2: true}; !maps.Equal(got, want) {
		t.Errorf("heartbeat placeholders = %v, want %v", got, want)
	}
}

// A placeholder holds no data, so it must never help elect anyone: a vote
// asked of it is dropped, unanswered, and it is never made to campaign.
func TestAPlaceholderNeverVotes(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.ApplyOperator(context.Background(), createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	for _, typ := range []raftpb.MessageType{
		raftpb.MessageType_MsgPreVote, raftpb.MessageType_MsgVote, raftpb.MessageType_MsgTimeoutNow,
	} {
		from, to, term, idx, logTerm := uint64(2), uint64(1), uint64(5), uint64(1000), uint64(4)
		if err := n.Deliver(2, &raftpb.Message{
			Type: &typ, From: &from, To: &to, Term: &term, Index: &idx, LogTerm: &logTerm,
		}); err != nil {
			t.Fatalf("deliver %v: %v", typ, err)
		}
	}
	g, err := n.group(2)
	if err != nil {
		t.Fatal(err)
	}
	if _, term, err := g.Status(); err != nil || term != 0 {
		t.Errorf("the placeholder is at term %d (%v) after a vote request at term 5: it took the request", term, err)
	}
	if err := n.Campaign(2); err == nil {
		t.Error("a placeholder was made to campaign")
	}
}

// Dropping a placeholder leaves nothing of it, and a replica that is not
// one is never dropped this way.
func TestDropPlaceholderLeavesNothing(t *testing.T) {
	n, cfg := placeholderNode(t)
	if err := n.dropPlaceholder(1); err == nil {
		t.Error("a normal replica was dropped as a placeholder")
	}
	wantRecord(t, n, 1, ReplicaNormal)
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	if err := n.dropPlaceholder(2); err != nil {
		t.Fatal(err)
	}
	wantNoRecord(t, n, 2)
	if n.IsPlaceholder(2) {
		t.Error("the dropped placeholder is still marked")
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openFor(t, cfg)
	wantNoRecord(t, n, 2)
}

// A running partition that has never been given a range record is checked
// by the vertices it holds, not taken as the whole keyspace: an order for
// a disjoint range is carried out, one over its vertices refused.
func TestCreateReplicaBesideARunningPartitionWithNoRangeRecord(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	n := openFor(t, cfg)
	var stubs []kv.Op
	for vid := uint64(10); vid < 20; vid++ {
		stubs = append(stubs, kv.Op{Key: kv.VertexStubKey(1, vid)})
	}
	if err := n.data.ApplyOps(stubs); err != nil {
		t.Fatal(err)
	}
	if has, err := n.hasRangeRecord(1); err != nil || has {
		t.Fatalf("partition 1 has a range record (%v)", err)
	}
	if err := n.createReplica(createOp(2, 1, 200, 300)); err != nil {
		t.Fatalf("CREATE_REPLICA of a range disjoint from partition 1's vertices: %v", err)
	}
	wantRecord(t, n, 2, ReplicaPlaceholder)
	err := n.createReplica(createOp(3, 1, 15, 30))
	if err == nil || !strings.Contains(err.Error(), "partition 3 overlaps partition 1 held here") {
		t.Fatalf("CREATE_REPLICA over partition 1's vertices: %v", err)
	}
}

// A drop that comes while an install is filling the placeholder never
// wipes the replica the install made: it is refused, and the replica stays
// normal and running. The drop is started between the install's decision
// to fill and its write.
func TestADropCannotEraseAJustFilledReplica(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	dropped := make(chan error, 1)
	var once sync.Once
	n.installDecidedHook = func(pid uint32) {
		once.Do(func() {
			go func() { dropped <- n.dropPlaceholder(pid) }()
			// Long enough for a drop that is not held off to finish.
			select {
			case err := <-dropped:
				dropped <- err
			case <-time.After(300 * time.Millisecond):
			}
		})
	}
	if err := n.finishInstall(2, 5, 0, 5); err != nil {
		t.Fatal(err)
	}
	if err := <-dropped; err == nil {
		t.Fatal("the drop went ahead against a replica the install had just filled")
	}
	wantRecord(t, n, 2, ReplicaNormal)
	if !slices.Contains(n.Partitions(), 2) || n.IsPlaceholder(2) {
		t.Errorf("partition 2 runs %v, placeholder %v: want running and filled",
			slices.Contains(n.Partitions(), 2), n.IsPlaceholder(2))
	}
}

// A repeated order for a placeholder whose group is not running starts it.
func TestCreateReplicaStartsAPlaceholderThatIsNotRunning(t *testing.T) {
	n, _ := placeholderNode(t)
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	n.stopGroup(2)
	if slices.Contains(n.Partitions(), 2) {
		t.Fatal("the placeholder still runs after its group stopped")
	}
	if err := n.createReplica(createOp(2, 3, 200, 300)); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(n.Partitions(), 2) || !n.IsPlaceholder(2) {
		t.Error("the repeated order did not start the placeholder")
	}
	wantRecord(t, n, 2, ReplicaPlaceholder)
}

// A normal replica held here that the order would replace -- its group
// stopped, or behind the order's conf_ver (removed while it was down) --
// does not answer for the placeholder: the order is refused, to be
// retried once the old replica is dropped. A filled replica that is a
// member at or past the order's conf_ver is the order done: a no-op.
func TestCreateReplicaRefusesOverAReplicaItWouldReplace(t *testing.T) {
	t.Run("stopped", func(t *testing.T) {
		n, _ := placeholderNode(t)
		n.stopGroup(1)
		err := n.createReplica(createOp(1, 2, 0, 100))
		if !errors.Is(err, ErrReplicaToReplace) {
			t.Fatalf("CREATE_REPLICA over a stopped replica: %v, want ErrReplicaToReplace", err)
		}
		wantRecord(t, n, 1, ReplicaNormal)
	})
	t.Run("behind the order", func(t *testing.T) {
		n, _, removedAt := missedNode(t, true)
		op := createOp(1, removedAt, 0, 100)
		op.Target = 3
		if err := n.createReplica(op); !errors.Is(err, ErrReplicaToReplace) {
			t.Fatalf("CREATE_REPLICA at %d over a replica at %d: %v, want ErrReplicaToReplace", removedAt, removedAt-1, err)
		}
		wantKept(t, n, 1)
	})
	t.Run("a repeat after the fill", func(t *testing.T) {
		n, _ := placeholderNode(t)
		waitFor(t, "leader", func() bool { _ = n.Campaign(1); return n.LeaderID(1) == 1 })
		cv, err := n.ConfVer(1)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.createReplica(createOp(1, cv, 0, 100)); err != nil {
			t.Fatalf("a repeated CREATE_REPLICA at %d over the member it made: %v", cv, err)
		}
	})
}

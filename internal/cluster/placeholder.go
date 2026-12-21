package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"slices"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// A placeholder is an empty replica PD ordered onto this store
// (CREATE_REPLICA): the first step of every add, before the leader adds it
// as a learner. It is filled only by a copy of the partition, never by
// replaying the log, and until then it holds no data -- so it never votes,
// never campaigns, and can be dropped at any time (dropPlaceholder), which
// is the cleanup for every abandoned add. Spec §2 of the replica repair
// design.

// ErrPlaceholder refuses what an unfilled placeholder must not do.
var ErrPlaceholder = errors.New("cluster: replica is a placeholder no copy has filled")

// ErrReplicaToReplace refuses a CREATE_REPLICA over a replica of the
// partition held here that the order would replace: stopped, out of its
// own configuration, or behind the order's conf_ver. Retryable: once the
// old replica is dropped the order is carried out.
var ErrReplicaToReplace = errors.New("cluster: an old replica of the partition is held here")

// createReplica carries out PD's CREATE_REPLICA on its target: this store.
// It records a placeholder, synced, and starts the partition's group with
// no peers and no data.
//
// How the target knows the order is current. The leader checks an
// operator against its group's conf_ver; the target has no group to check
// against, so it checks what it holds instead:
//   - a tombstone above the order's conf_ver refuses it: a stale order
//     never brings back a replica removed here. The removal raised the
//     conf_ver to the tombstone's, so an order planned before it carries
//     less; one at the tombstone's own was planned by a PD that had seen
//     the removal, and is carried out (a remove-then-re-add on one store);
//   - a partition held here, normal or placeholder, whose range overlaps
//     the order's refuses it: the order was computed against a topology
//     this store has moved past (or PD's has, and this store has not);
//   - a placeholder of the partition makes it a no-op, so PD may repeat
//     the order until the heartbeat reports the placeholder; so does a
//     normal replica that is a running member at or past the order's
//     conf_ver (the order done). Any other normal replica is an old one
//     the order would replace, and the order is refused until it is
//     dropped (ErrReplicaToReplace).
//
// What gets past these checks yet is stale anyway costs one empty replica
// that holds no data and takes no part in elections, which PD drops when
// its sequence is abandoned. The step that changes the group -- the
// learner add -- is the leader's, and is checked by conf_ver there.
func (n *Node) createReplica(op *rpc.Operator) error {
	pid := op.GetPartitionId()
	want := kv.VIDRange{Lo: op.GetRangeLo(), Hi: op.GetRangeHi()}
	switch {
	case !n.cfg.keepsRecords():
		return fmt.Errorf("cluster: node %d keeps no replica records, so it cannot hold a placeholder for partition %d",
			n.cfg.NodeID, pid)
	case op.GetTarget() != n.cfg.NodeID:
		return fmt.Errorf("cluster: CREATE_REPLICA of partition %d targets node %d, not this node (%d)",
			pid, op.GetTarget(), n.cfg.NodeID)
	case want.Empty():
		return fmt.Errorf("cluster: CREATE_REPLICA of partition %d names no range", pid)
	}
	// Before anything is written: a refused store creates nothing.
	if n.PDRefusal() != nil {
		return fmt.Errorf("cluster: create partition %d: %w", pid, ErrRefused)
	}
	// A donor retired in the placeholder's batch has its group stopped
	// and its rows dropped once placeMu is released (deferred first, so
	// run last): an install finishing on its loop may want placeMu.
	var retired []uint32
	defer func() {
		for _, q := range retired {
			if err := n.dropRetired(q); err != nil {
				log.Printf("cluster: node %d: drop partition %d, retired as partition %d was made here: %v",
					n.cfg.NodeID, q, pid, err)
			}
		}
	}()
	n.placeMu.Lock()
	defer n.placeMu.Unlock()
	if n.dropping[pid] {
		return fmt.Errorf("cluster: partition %d's placeholder is being dropped here", pid)
	}
	recs, err := n.replicaRecords()
	if err != nil {
		return err
	}
	cur, held := recs[pid]
	if held && cur.State == ReplicaTombstone && cur.ConfVer > op.GetConfVer() {
		return fmt.Errorf("cluster: partition %d was removed here at conf_ver %d", pid, cur.ConfVer)
	}
	// Donors an earlier replica of pid here stopped short of absorbing
	// (marks): retired with the placeholder when PD proves the merge,
	// kept -- and, overlapping it, refusing the order below until a check
	// retires them -- when not; see marksAtCreate.
	markOps, retire, err := n.marksAtCreate(pid, cur, held)
	if err != nil {
		return err
	}
	for other, r := range recs {
		if other == pid || r.State == ReplicaTombstone || slices.Contains(retire, other) {
			continue
		}
		have, err := n.heldRange(other, r)
		if err != nil {
			return err
		}
		if have.Lo < want.Hi && want.Lo < have.Hi {
			err := fmt.Errorf("cluster: partition %d overlaps partition %d held here", pid, other)
			log.Printf("cluster: node %d: CREATE_REPLICA refused: %v ([%d,%d) against [%d,%d))",
				n.cfg.NodeID, err, want.Lo, want.Hi, have.Lo, have.Hi)
			return err
		}
	}
	if held && cur.State == ReplicaPlaceholder {
		// Made already: the order is repeated until PD hears of it. A
		// placeholder whose group is not running -- its start failed --
		// is started now.
		if _, err := n.group(pid); err != nil {
			return n.startGroup(pid, Partition{})
		}
		return nil
	}
	if held && cur.State == ReplicaNormal {
		// The order done -- its placeholder filled and added -- or an old
		// replica it would replace: removed and not yet dropped (a
		// remove-then-re-add on this store), or removed while it was down
		// and never told. Answering for the old one would be fatal: PD
		// would add it as the learner, then see this store listed and
		// never drop it, and it would never be filled. Only a member
		// running at or past the order's conf_ver is the order done.
		g, err := n.group(pid)
		switch {
		case err != nil:
			err = fmt.Errorf("%w: partition %d's group is not running", ErrReplicaToReplace, pid)
		case !isMember(g.ConfState(), n.cfg.NodeID):
			err = fmt.Errorf("%w: partition %d's configuration leaves this node out", ErrReplicaToReplace, pid)
		case g.ConfVer() < op.GetConfVer():
			err = fmt.Errorf("%w: partition %d is at conf_ver %d here, below the order's %d",
				ErrReplicaToReplace, pid, g.ConfVer(), op.GetConfVer())
		}
		if err != nil {
			log.Printf("cluster: node %d: CREATE_REPLICA refused until the old replica is dropped: %v", n.cfg.NodeID, err)
		}
		return err
	}
	// Ids are never reused, so a partition merged away here is never
	// created again: an order for one is not PD's.
	if retired, err := n.isRetired(pid); err != nil {
		return err
	} else if retired {
		return fmt.Errorf("cluster: partition %d was merged away here", pid)
	}
	if _, err := n.group(pid); err == nil {
		return fmt.Errorf("cluster: partition %d runs here with no replica record", pid)
	}
	if held {
		// A replica removed here may have left its log and rows: the
		// placeholder starts from nothing.
		if err := n.dropReplicaState(pid); err != nil {
			return fmt.Errorf("cluster: create partition %d over its tombstone: %w", pid, err)
		}
	}
	rec := ReplicaRecord{State: ReplicaPlaceholder, ConfVer: op.GetConfVer(), Range: want}
	if err := n.writeMeta(append([]kv.Op{replicaOp(pid, rec)}, markOps...)); err != nil {
		return fmt.Errorf("cluster: record partition %d: %w", pid, err)
	}
	if err := n.data.Sync(); err != nil {
		return err
	}
	retired = retire
	// No peers: a placeholder never bootstraps a configuration. The copy
	// brings the partition's.
	if err := n.startGroup(pid, Partition{}); err != nil {
		return err
	}
	log.Printf("cluster: node %d: partition %d: placeholder created at conf_ver %d over [%d,%d) (voters %v); "+
		"a copy fills it", n.cfg.NodeID, pid, rec.ConfVer, want.Lo, want.Hi, op.GetVoters())
	return nil
}

// heldRange is the range a partition held here covers, for the overlap
// check:
//   - a placeholder's, from its record;
//   - any other's, from its range record: the meta its log applied
//     (adoption, a split or a merge), which is what it serves;
//   - a running group's with no range record, the span of the vertices it
//     has applied, which is all it serves: such a partition has never been
//     given a range, and taking it as the whole keyspace would refuse every
//     order until it adopted one. Empty when it holds none.
//   - only a partition with no running group and no range record has
//     nothing to go by; it is taken as the whole keyspace, and logged once.
func (n *Node) heldRange(pid uint32, r ReplicaRecord) (kv.VIDRange, error) {
	if r.State == ReplicaPlaceholder && !r.Range.Empty() {
		return r.Range, nil
	}
	if has, err := n.hasRangeRecord(pid); err != nil {
		return kv.VIDRange{}, err
	} else if has {
		return n.Range(pid)
	}
	if _, err := n.group(pid); err == nil {
		return n.vertexSpan(pid)
	}
	if _, logged := n.wholeRangeLogged.LoadOrStore(pid, true); !logged {
		log.Printf("cluster: node %d: partition %d has no range record and no running group; "+
			"a CREATE_REPLICA here is checked against it as the whole keyspace", n.cfg.NodeID, pid)
	}
	return kv.FullRange(), nil
}

// vertexSpan is [lowest, highest+1) of the vertex ids pid holds here: the
// smallest range covering its vertices, empty if it holds none. Two
// seeks, keys only.
func (n *Node) vertexSpan(pid uint32) (kv.VIDRange, error) {
	var span kv.VIDRange
	prefix := kv.VertexStubKey(pid, 0)[:kv.HdrLen]
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		first, last, ok, err := x.FirstAndLastKeys(prefix)
		if err != nil || !ok {
			return err
		}
		if len(first) != kv.StubKeyLen || len(last) != kv.StubKeyLen {
			return fmt.Errorf("cluster: partition %d holds a vertex stub key of %d or %d bytes, want %d",
				pid, len(first), len(last), kv.StubKeyLen)
		}
		hi := binary.BigEndian.Uint64(last[kv.HdrLen:])
		span = kv.VIDRange{Lo: binary.BigEndian.Uint64(first[kv.HdrLen:]), Hi: max(hi+1, hi)} // the top id saturates
		return nil
	})
	return span, err
}

// dropPlaceholder stops a placeholder's group and deletes its raft log and
// its record. It refuses a replica that is not a placeholder: a copy has
// filled it, or it was never one, and it holds data.
//
// The record goes last: a crash midway leaves a placeholder that the next
// start runs, empty, and that can be dropped again.
func (n *Node) dropPlaceholder(pid uint32) error {
	n.placeMu.Lock()
	r, ok, err := n.replicaRecord(pid)
	if err == nil && (!ok || r.State != ReplicaPlaceholder) {
		err = fmt.Errorf("cluster: partition %d is no placeholder here (record %+v, present %v)", pid, r, ok)
	}
	if err == nil && n.dropping[pid] {
		err = fmt.Errorf("cluster: partition %d's placeholder is being dropped already", pid)
	}
	if err != nil {
		n.placeMu.Unlock()
		return err
	}
	// From here an install that finishes is refused (fill), so the
	// record stays a placeholder's. placeMu is not held while the group
	// stops: the group's loop may be waiting for it, in fill.
	n.dropping[pid] = true
	n.placeMu.Unlock()
	defer func() {
		n.placeMu.Lock()
		delete(n.dropping, pid)
		n.placeMu.Unlock()
	}()

	n.stopGroup(pid)
	// Defence: an install the stop waited for cannot have filled it --
	// fill refuses once dropping is set -- but if the record says
	// otherwise, the replica holds data and is started again, not wiped.
	n.placeMu.Lock()
	r, ok, err = n.replicaRecord(pid)
	n.placeMu.Unlock()
	if err != nil {
		return err
	}
	if !ok || r.State != ReplicaPlaceholder {
		if ok && r.State == ReplicaNormal {
			if err := n.startGroup(pid, Partition{}); err != nil {
				return fmt.Errorf("cluster: partition %d was filled while it was dropped, and restarting it failed: %w", pid, err)
			}
		}
		return fmt.Errorf("cluster: partition %d is no placeholder here any more (record %+v, present %v); not dropped", pid, r, ok)
	}
	if err := n.dropReplicaState(pid); err != nil {
		return fmt.Errorf("cluster: drop placeholder %d: %w", pid, err)
	}
	if err := n.writeMeta([]kv.Op{{Key: kv.ReplicaStateKey(pid), Delete: true}}); err != nil {
		return fmt.Errorf("cluster: drop placeholder %d's record: %w", pid, err)
	}
	if err := n.data.Sync(); err != nil {
		return fmt.Errorf("cluster: drop placeholder %d's record: %w", pid, err)
	}
	n.mu.Lock()
	delete(n.placeholderSince, pid)
	n.mu.Unlock()
	log.Printf("cluster: node %d: partition %d: placeholder dropped", n.cfg.NodeID, pid)
	return nil
}

// dropReplicaState deletes what this node holds of pid: its rows, what is
// cached of them, and its raft log. pid's group is not running.
func (n *Node) dropReplicaState(pid uint32) error {
	if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
		return fmt.Errorf("drop rows: %w", err)
	}
	n.forgetNewestTS(pid)
	n.locks.forget(pid)
	if err := n.raft.DropGroup(uint64(pid)); err != nil {
		return fmt.Errorf("drop raft log: %w", err)
	}
	return nil
}

// completeInstall clears pid's install marker and, if pid is a
// placeholder, makes its record normal: one write, synced, then the
// placeholder is unmarked. Refused for a placeholder being dropped.
//
// placeMu is held from the decision through the sync and the unmark, so
// dropPlaceholder either sees the record normal and refuses, or has set
// dropping first and this refuses. dropPlaceholder never holds placeMu
// while it waits for the group to stop, so this, on the group's loop,
// cannot deadlock with it.
func (n *Node) completeInstall(pid uint32) error {
	n.placeMu.Lock()
	defer n.placeMu.Unlock()
	ops, filled, err := n.installDoneOps(pid)
	if err != nil {
		return err
	}
	if hook := n.installDecidedHook; hook != nil {
		hook(pid)
	}
	if err := n.writeMeta(ops); err != nil {
		return fmt.Errorf("cluster: partition %d: unmark install: %w", pid, err)
	}
	// Durable before the caller lets go of what it installed from: the
	// data store runs without fsync, and the staged file, or an old raftdb
	// record's dump, is the only other copy.
	if err := n.data.Sync(); err != nil {
		return fmt.Errorf("cluster: partition %d: install: sync: %w", pid, err)
	}
	if filled {
		n.filled(pid)
	}
	return nil
}

// installDoneOps is the write that completes pid's install: the install
// marker cleared and, if pid is a placeholder, its record made normal.
// filled reports the second. placeMu is held.
func (n *Node) installDoneOps(pid uint32) (ops []kv.Op, filled bool, err error) {
	ops = []kv.Op{{Key: kv.InstallingKey(pid), Val: nil}}
	if !n.cfg.keepsRecords() {
		return ops, false, nil
	}
	r, ok, err := n.replicaRecord(pid)
	if err != nil || !ok || r.State != ReplicaPlaceholder {
		return ops, false, err
	}
	if n.dropping[pid] {
		return nil, false, fmt.Errorf("cluster: partition %d: %w being dropped", pid, ErrPlaceholder)
	}
	return append(ops, replicaOp(pid, ReplicaRecord{State: ReplicaNormal, ConfVer: r.ConfVer})), true, nil
}

// filled marks pid's placeholder filled, once its record says so durably:
// from here it votes.
func (n *Node) filled(pid uint32) {
	n.mu.Lock()
	delete(n.unfilled, pid)
	delete(n.placeholderSince, pid)
	n.mu.Unlock()
	log.Printf("cluster: node %d: partition %d: a copy filled the placeholder; it is a replica like any other",
		n.cfg.NodeID, pid)
}

// isUnfilled reports whether pid runs here as a placeholder no copy has
// filled.
func (n *Node) isUnfilled(pid uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.unfilled[pid]
}

// electionMessage reports whether t asks a replica to take part in an
// election: to vote, or to stand.
func electionMessage(t raftpb.MessageType) bool {
	return t == raftpb.MessageType_MsgVote || t == raftpb.MessageType_MsgPreVote ||
		t == raftpb.MessageType_MsgTimeoutNow
}

// IsPlaceholder reports whether pid runs here as a placeholder no copy has
// filled yet. A test helper, for test/cluster: the node reads isUnfilled.
func (n *Node) IsPlaceholder(pid uint32) bool { return n.isUnfilled(pid) }

// ReplicaStateForTest reads pid's replica record: its state, and whether
// there is one. A test helper, for test/cluster.
func (n *Node) ReplicaStateForTest(pid uint32) (ReplicaState, bool, error) {
	r, ok, err := n.replicaRecord(pid)
	return r.State, ok, err
}

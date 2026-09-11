package cluster

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/hlc"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// applyGC runs txn.GC on this replica's copy at the safe point the
// command names. Every replica applies the same command at the same log
// index, so they reclaim the same versions and stay identical.
func (n *Node) applyGC(pid uint32, index uint64, c *rpc.GCCommand) error {
	if c.GetPid() != pid {
		return raftx.Reject(fmt.Errorf(
			"cluster: gc for partition %d applied to partition %d", c.GetPid(), pid))
	}
	ops, err := n.data.Simulate(func(x *kv.Txn) error {
		_, err := txn.GC(x, pid, c.GetSafePoint())
		return err
	})
	if err != nil {
		return fmt.Errorf("cluster: partition %d: gc at %d: %w", pid, index, err)
	}
	ops = append(ops, appliedOp(pid, index))
	if !n.data.Managed() {
		return n.data.ApplyOps(ops)
	}
	if c.GetCommitTs() == 0 {
		return raftx.Reject(fmt.Errorf(
			"cluster: partition %d: managed gc carries no commit timestamp", pid))
	}
	return n.data.ApplyOpsAt(c.GetCommitTs(), ops)
}

// ProposeGC replicates a GC of pid at safePoint. Only the leader can
// propose; a follower gets raft's error.
func (n *Node) ProposeGC(ctx context.Context, pid uint32, safePoint uint64) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	ts, err := n.commitTS(ctx, pid)
	if err != nil {
		return err
	}
	b, err := proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Gc{
		Gc: &rpc.GCCommand{Pid: pid, SafePoint: safePoint, CommitTs: ts},
	}})
	if err != nil {
		return err
	}
	return g.ProposeWait(ctx, b)
}

// GCSafePoint is the safe point txn.GC has advanced to in pid on this
// replica. Zero means GC has never run.
func (n *Node) GCSafePoint(pid uint32) (uint64, error) {
	var out uint64
	err := n.Read(pid, func(x *kv.Txn) error {
		var err error
		out, err = txn.SafePoint(x, pid)
		return err
	})
	return out, err
}

// RunGC proposes a GC of every partition this node leads, every
// `every`, at a safe point `horizon` behind the wall clock.
//
// The horizon is what makes the safe point a promise the node can keep
// without knowing about other coordinators' transactions. Percolator
// locks expire after their TTL, so a transaction older than the TTL is
// either decided or about to be rolled back by resolution; a horizon
// comfortably above the TTL means no lock can still be live below it.
// Readers are the residual risk -- a snapshot read older than the horizon
// is refused with txn.ErrSnapshotTooOld rather than answered wrongly --
// so the horizon should be far above any read a client is expected to
// hold. Minutes, not seconds.
//
// Leader-only, because only the leader can propose. A follower that
// becomes leader picks up on its next tick; a leader that steps down
// stops. GC that lands on a stale leader is harmless: it is a proposal,
// and raft refuses it.
func (n *Node) RunGC(stop <-chan struct{}, every, horizon time.Duration) {
	if every <= 0 {
		every = 5 * time.Minute
	}
	if horizon < time.Minute {
		// Below the lock TTL a live transaction's versions could be
		// reclaimed. Clamped rather than refused so a misconfiguration
		// degrades to slower reclamation, not to data loss.
		horizon = time.Minute
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			safe := hlc.Encode(time.Now().Add(-horizon).UnixMilli(), 0)
			for _, pid := range n.Partitions() {
				if !n.IsLeader(pid) {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), every)
				if err := n.ProposeGC(ctx, pid, safe); err != nil {
					log.Printf("cluster: node %d: gc partition %d: %v", n.cfg.NodeID, pid, err)
				}
				cancel()
			}
		}
	}()
}

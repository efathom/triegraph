package cluster

import (
	"context"
	"fmt"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// moveReplica relocates a partition's replica from source to target.
//
// Add BEFORE remove, always. Remove-then-add takes a three-voter group down
// to two and back, and any single failure inside that window is a lost
// quorum. Add-then-remove goes 3 -> 4 -> 3, which survives one failure
// throughout.
//
// Each step is its own Raft configuration change: raft permits only one at a
// time, so they are sequenced rather than batched.
func (n *Node) moveReplica(ctx context.Context, pid uint32, source, target uint64) error {
	if source == 0 || target == 0 || source == target {
		return fmt.Errorf("cluster: move partition %d from %d to %d is not a move",
			pid, source, target)
	}
	g, err := n.group(pid)
	if err != nil {
		return err
	}

	// 1. Add the target, and wait for it to be a voter.
	if !contains(g.ConfState().GetVoters(), target) {
		typ, id := raftpb.ConfChangeAddNode, target
		if err := g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
			return fmt.Errorf("cluster: move partition %d: add %d: %w", pid, target, err)
		}
		if err := n.waitForVoter(ctx, pid, target, true); err != nil {
			return err
		}
	}

	// 2. If the source leads, hand leadership over first. Removing the
	//    leader works, but it forces an election the move did not need.
	if g.LeaderID() == source {
		if err := g.TransferLeader(target); err != nil {
			return fmt.Errorf("cluster: move partition %d: transfer leadership: %w", pid, err)
		}
	}

	// 3. Remove the source.
	typ, id := raftpb.ConfChangeRemoveNode, source
	if err := g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		return fmt.Errorf("cluster: move partition %d: remove %d: %w", pid, source, err)
	}
	return n.waitForVoter(ctx, pid, source, false)
}

// waitForVoter blocks until a node is (or is not) a voter in a partition.
func (n *Node) waitForVoter(ctx context.Context, pid uint32, id uint64, want bool) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	for {
		if contains(g.ConfState().GetVoters(), id) == want {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: partition %d: waiting for node %d to be a voter=%v: %w",
				pid, id, want, ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func contains(xs []uint64, x uint64) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

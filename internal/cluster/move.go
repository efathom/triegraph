package cluster

import (
	"context"
	"fmt"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// moveReplica vacates source once target holds the partition as a voter.
//
// It adds nothing. PD adds the target first, by the sequence every add
// takes -- an empty placeholder, a learner, a copy, then a vote -- so the
// group goes 3 -> 4 -> 3 and survives one failure throughout, and never
// holds an empty replica that votes. Adding the target here, straight to
// voter, was exactly that. A target that is not a voter yet is refused:
// the add is not done.
func (n *Node) moveReplica(ctx context.Context, pid uint32, source, target uint64) error {
	if source == 0 || target == 0 || source == target {
		return fmt.Errorf("cluster: move partition %d from %d to %d is not a move",
			pid, source, target)
	}
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	if !contains(g.ConfState().GetVoters(), target) {
		return fmt.Errorf("cluster: move partition %d: target %d is not a voter yet", pid, target)
	}

	// 1. If the source leads, hand leadership over first. Removing the
	//    leader works, but it forces an election the move did not need.
	if g.LeaderID() == source {
		if err := g.TransferLeader(target); err != nil {
			return fmt.Errorf("cluster: move partition %d: transfer leadership: %w", pid, err)
		}
	}

	// 2. Remove the source.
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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// ErrStaleOperator means PD computed an operator against a membership this
// partition has since moved past.
var ErrStaleOperator = errors.New("cluster: operator was computed against a stale epoch")

// Voters reports a partition's current membership, from raft rather than
// from PD — this node's own ConfState is the authority on where it is.
func (n *Node) Voters(pid uint32) ([]uint64, error) {
	g, err := n.group(pid)
	if err != nil {
		return nil, err
	}
	return append([]uint64(nil), g.ConfState().GetVoters()...), nil
}

// confVer is this node's local epoch for a partition: the number of
// membership changes its own log has applied.
// ConfVer is the partition group's current configuration version. An
// operator carries the version it was computed against, and
// ApplyOperator refuses one that no longer matches.
func (n *Node) ConfVer(pid uint32) (uint64, error) { return n.confVer(pid) }

func (n *Node) confVer(pid uint32) (uint64, error) {
	g, err := n.group(pid)
	if err != nil {
		return 0, err
	}
	return g.ConfVer(), nil
}

// ApplyOperator performs one PD instruction.
//
// The epoch check comes first and is not advisory. An operator computed
// against a superseded membership would UNDO the change that superseded it,
// and since both are legitimate ConfChanges, no later check would catch it.
func (n *Node) ApplyOperator(ctx context.Context, op *rpc.Operator) error {
	if op.GetKind() == rpc.Operator_NOOP {
		return nil
	}
	pid := op.GetPartitionId()
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	local, err := n.confVer(pid)
	if err != nil {
		return err
	}
	if op.GetConfVer() != local {
		return fmt.Errorf("%w: partition %d is at conf_ver %d, the operator carries %d",
			ErrStaleOperator, pid, local, op.GetConfVer())
	}

	switch op.GetKind() {
	case rpc.Operator_ADD_LEARNER:
		typ, id := raftpb.ConfChangeAddLearnerNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_REMOVE_LEARNER:
		// The same removal raft uses for a voter: a learner is a member of
		// the configuration, just a non-voting one.
		typ, id := raftpb.ConfChangeRemoveNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_ADD_REPLICA:
		typ, id := raftpb.ConfChangeAddNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_REMOVE_REPLICA:
		typ, id := raftpb.ConfChangeRemoveNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_TRANSFER_LEADER:
		return g.TransferLeader(op.GetTarget())
	case rpc.Operator_SPLIT:
		if op.GetNewPartitionId() == 0 || op.GetSplitAt() == 0 {
			return fmt.Errorf("cluster: SPLIT for partition %d names no %s",
				pid, splitMissing(op))
		}
		return n.Split(ctx, pid, op.GetNewPartitionId(), op.GetSplitAt())
	case rpc.Operator_MERGE:
		if op.GetSource() == 0 {
			return fmt.Errorf("cluster: MERGE into partition %d names no donor", pid)
		}
		return n.Merge(ctx, pid, uint32(op.GetSource()))
	case rpc.Operator_MOVE_REPLICA:
		return n.moveReplica(ctx, pid, op.GetSource(), op.GetTarget())
	}
	return fmt.Errorf("cluster: unknown operator kind %v", op.GetKind())
}

// heartbeatRequest describes this node to PD.
func (n *Node) heartbeatRequest() *rpc.StoreHeartbeatRequest {
	n.mu.RLock()
	pids := make([]uint32, 0, len(n.groups))
	for pid := range n.groups {
		pids = append(pids, pid)
	}
	n.mu.RUnlock()

	req := &rpc.StoreHeartbeatRequest{
		Store: &rpc.StorePb{
			Id:             n.cfg.NodeID,
			Addr:           n.cfg.Addr,
			PartitionCount: int32(len(pids)),
		},
	}
	req.PartitionBytes = map[uint32]uint64{}
	leaders := 0
	for _, pid := range pids {
		g, err := n.group(pid)
		if err != nil {
			continue
		}
		lead := g.LeaderID()
		if lead == n.cfg.NodeID {
			leaders++
		}
		r, err := n.Range(pid)
		if err != nil {
			continue
		}
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id:     pid,
			Voters: append([]uint64(nil), g.ConfState().GetVoters()...),
			// Reported from the ConfState, which is how PD learns a
			// learner exists at all: nothing else tells it.
			Learners: append([]uint64(nil), g.ConfState().GetLearners()...),
			Leader:   lead,
			ConfVer:  g.ConfVer(),
			RangeLo:  r.Lo,
			RangeHi:  r.Hi,
		})
		if sz, err := n.data.PartitionSize(pid); err == nil {
			req.PartitionBytes[pid] = sz
		}
	}
	req.Store.LeaderCount = int32(leaders)
	return req
}

// StartPDLink runs the heartbeat loop until the node closes.
//
// Operators arrive in the heartbeat RESPONSE, so PD never dials a store.
// A failed heartbeat is logged and retried on the next tick: PD being
// briefly unreachable must not stop a store from serving traffic it already
// has the data for.
func (n *Node) StartPDLink(c *pd.Client, every time.Duration) {
	// Retained, not just used for heartbeats: on a managed store every
	// write needs a timestamp that orders across partitions, and PD is
	// the only thing that can supply one.
	n.pd.Store(c)
	if every <= 0 {
		every = 5 * time.Second // spec §6.5: store heartbeats every 5s
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-n.gcOff:
				return
			case <-t.C:
			}
			ctx, cancel := context.WithTimeout(context.Background(), every)
			ops, err := c.Heartbeat(ctx, n.heartbeatRequest())
			if err != nil {
				cancel()
				log.Printf("cluster: node %d: PD heartbeat: %v", n.cfg.NodeID, err)
				continue
			}
			for _, op := range ops {
				if err := n.ApplyOperator(ctx, op); err != nil {
					// A stale operator is expected during reconfiguration
					// and is not worth alarming about; anything else is.
					if !errors.Is(err, ErrStaleOperator) {
						log.Printf("cluster: node %d: operator %v on partition %d: %v",
							n.cfg.NodeID, op.GetKind(), op.GetPartitionId(), err)
					}
				}
			}
			cancel()
		}
	}()
}

// splitMissing names which half of a SPLIT operator the caller left out.
func splitMissing(op *rpc.Operator) string {
	if op.GetNewPartitionId() == 0 {
		return "new partition id"
	}
	return "cut point"
}

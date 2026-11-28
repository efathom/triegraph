package cluster

import (
	"context"
	"log"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/rpc"
)

// defaultCloseInterval is how often an idle partition's time is closed
// when Config.CloseInterval is zero.
const defaultCloseInterval = time.Second

// applyClose advances the partition's newest timestamp and nothing else.
// Same rule as every timestamped command: the freshness check comes
// first, so a stale close is refused and records nothing; an accepted one
// records only the applied state, in one batch with L.
//
// Listeners hear of it with no ops: a consumer ordering events by
// timestamp learns that time on this partition has reached store_ts.
func (n *Node) applyClose(pid uint32, index uint64, c *rpc.CloseCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	if err := n.landApplied(pid, index, c.GetStoreTs(), nil); err != nil {
		return err
	}
	n.notifyApplied(pid, c.GetStoreTs(), index, nil)
	return nil
}

// proposeClose replicates a close of pid at a fresh store timestamp.
func (n *Node) proposeClose(ctx context.Context, pid uint32) error {
	return n.proposeFresh(ctx, pid, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Close{
			Close: &rpc.CloseCommand{StoreTs: ts},
		}})
	})
}

// runCloser proposes a close, every `every`, for each partition this node
// leads that applied nothing since the previous tick.
//
// "Applied nothing" is the applied index not having moved across one
// interval. A close is itself an applied entry, so the index is re-read
// after proposing and that is what the next tick compares against: an
// idle partition gets a close every interval, a partition taking writes
// gets none. The first tick for a partition only records its index.
//
// Leader-only, like RunGC: only the leader can propose, a new leader
// picks up on its next tick, and a close proposed to a stale leader is
// refused by raft. Not started on an unmanaged store (no timestamps to
// advance) or for a negative interval.
func (n *Node) runCloser(stop <-chan struct{}, every time.Duration) {
	if every < 0 || !n.data.Managed() {
		return
	}
	if every == 0 {
		every = defaultCloseInterval
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		seen := map[uint32]uint64{}
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			for _, pid := range n.Partitions() {
				idx, err := n.AppliedIndex(pid)
				if err != nil {
					continue
				}
				prev, known := seen[pid]
				seen[pid] = idx
				if !known || idx != prev || !n.IsLeader(pid) {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), every)
				err = n.proposeClose(ctx, pid)
				cancel()
				if err != nil {
					log.Printf("cluster: node %d: close partition %d: %v", n.cfg.NodeID, pid, err)
					continue
				}
				if idx, err := n.AppliedIndex(pid); err == nil {
					seen[pid] = idx
				}
			}
		}
	}()
}

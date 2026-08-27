package cluster

import (
	"context"
	"errors"
	"fmt"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// ErrBadSplit means the requested cut is not a legal one.
var ErrBadSplit = errors.New("cluster: invalid split")

// Split cuts a partition at a vertex id, giving [splitAt, hi) to newPID.
//
// It replicates ONE command. Every replica then derives the new partition's
// rows from its own copy of the data — see applySplit — so nothing is
// transferred and there is no window in which the two halves disagree.
func (n *Node) Split(ctx context.Context, pid, newPID uint32, splitAt uint64) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	if newPID == 0 || newPID == pid {
		return fmt.Errorf("%w: new partition id %d", ErrBadSplit, newPID)
	}
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	// A cut at either bound moves everything or nothing. Both leave a
	// partition with an empty range, which no vertex routes to and which the
	// scheduler would then try to merge away — a lot of work for a no-op.
	if splitAt <= r.Lo || splitAt >= r.Hi {
		return fmt.Errorf("%w: cut at %d is outside partition %d's range [%d,%d)",
			ErrBadSplit, splitAt, pid, r.Lo, r.Hi)
	}
	b, err := encodeSplit(newPID, splitAt)
	if err != nil {
		return err
	}
	return g.ProposeWait(ctx, b)
}

// applySplit runs on EVERY replica, from the group's loop goroutine.
//
// The new partition's contents are derived here rather than shipped, because
// every replica of a partition holds identical bytes at a given applied
// index — which is exactly what the plan-1 exit gate proves. ExtractRange is
// a deterministic function of those bytes, so every replica computes the
// same result.
//
// The move, both range records and the applied index land in ONE batch, so a
// crash is either before the split or after it, never inside.
func (n *Node) applySplit(pid uint32, index uint64, c *rpc.SplitCommand) error {
	newPID, splitAt := c.GetNewPid(), c.GetSplitAt()
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	if splitAt <= r.Lo || splitAt >= r.Hi {
		// Already applied, or not valid against this state. Idempotent
		// rather than fatal: a replayed entry must not kill the replica
		// applying it.
		return n.recordApplied(pid, index)
	}

	moved, err := n.data.ExtractRange(pid, splitAt, r.Hi, newPID)
	if err != nil {
		return fmt.Errorf("cluster: split %d at %d: extract: %w", pid, splitAt, err)
	}
	ops := make([]kv.Op, 0, len(moved)+3)
	ops = append(ops, moved...)
	ops = append(ops,
		rangeOp(pid, kv.VIDRange{Lo: r.Lo, Hi: splitAt}),
		rangeOp(newPID, kv.VIDRange{Lo: splitAt, Hi: r.Hi}),
		appliedOp(pid, index),
	)
	if err := n.data.ApplyOps(ops); err != nil {
		return fmt.Errorf("cluster: split %d: write new partition: %w", pid, err)
	}
	// Deleted after the new rows commit. The reverse order would leave a
	// crash window in which the rows exist nowhere.
	if err := n.data.DeleteRange(pid, splitAt, r.Hi); err != nil {
		return fmt.Errorf("cluster: split %d: drop moved range: %w", pid, err)
	}

	// Start the new group. Same voters: the data is already on all of them.
	// This is a DIFFERENT group, so starting it from this group's loop
	// goroutine is not re-entrant.
	voters, err := n.Voters(pid)
	if err != nil {
		return err
	}
	if err := n.startGroup(newPID, Partition{Voters: voters}); err != nil {
		return fmt.Errorf("cluster: split %d: start partition %d: %w", pid, newPID, err)
	}
	return nil
}

// Partitions lists the partitions this node currently hosts.
func (n *Node) Partitions() []uint32 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]uint32, 0, len(n.groups))
	for pid := range n.groups {
		out = append(out, pid)
	}
	return out
}

// discoverPartitions finds partitions this store holds data for, by their
// range records.
//
// Partitions created by a split are not in the static config. Their range
// record is the evidence they exist — a store that read only the config
// would silently drop half its data on restart. Voters are inherited from
// the configured partitions, which is correct while split keeps the same
// voters; Move is what changes them.
func (n *Node) discoverPartitions() (map[uint32][]uint64, error) {
	out := map[uint32][]uint64{}
	var voters []uint64
	for _, p := range n.cfg.Partitions {
		if len(p.Voters) > len(voters) {
			voters = p.Voters
		}
	}
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(k, _ []byte) error {
			if len(k) == kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagPartitionRange {
				out[kv.PartitionOf(k)] = voters
			}
			return nil
		})
	})
	return out, err
}

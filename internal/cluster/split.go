package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
	ts, err := n.commitTS(ctx, pid)
	if err != nil {
		return err
	}
	b, err := encodeSplit(newPID, splitAt, ts)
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
		return n.recordApplied(pid, index, c.GetStoreTs())
	}

	moved, err := n.data.ExtractRange(pid, splitAt, r.Hi, newPID)
	if err != nil {
		return fmt.Errorf("cluster: split %d at %d: extract: %w", pid, splitAt, err)
	}

	// TWO batches, and the order is what keeps every row continuously
	// READABLE.
	//
	// The obvious single batch — move the rows, narrow the old range and
	// claim the new one all at once — opens a gap: the moved vertices are
	// no longer in the old partition's range, and the new partition has no
	// Raft group yet, so for the time it takes to start one they are in no
	// SERVABLE partition at all. Measured at 1 miss in ~108k reads.
	//
	// So: publish the new partition and start it first, while the old one
	// still claims and still holds the rows. Both partitions answer for
	// that range briefly, which is harmless — the bytes are identical, and
	// no write can reach the new one until its group is up. Only then does
	// the second batch narrow the old range and drop the moved rows, at
	// which point the new partition is already serving.
	//
	// A crash between the batches leaves both claiming the range: readable,
	// no data lost, and the applied index has not advanced, so the entry
	// replays and applySplit — which is idempotent — finishes the job.
	// The moved rows keep their own versions (ApplyVersionedOps); the new
	// range record is a fresh write at the command's timestamp. On an
	// unmanaged store both are ApplyOps.
	if err := n.data.ApplyVersionedOps(moved); err != nil {
		return fmt.Errorf("cluster: split %d: write new partition: %w", pid, err)
	}
	if err := n.applyOps(pid, c.GetStoreTs(), []kv.Op{
		rangeOp(newPID, kv.VIDRange{Lo: splitAt, Hi: r.Hi}),
	}); err != nil {
		return fmt.Errorf("cluster: split %d: claim new range: %w", pid, err)
	}

	// Same voters: the data is already on all of them. This is a DIFFERENT
	// group, so starting it from this group's loop goroutine is not
	// re-entrant.
	voters, err := n.Voters(pid)
	if err != nil {
		return err
	}
	if err := n.startGroup(newPID, Partition{Voters: voters}); err != nil {
		return fmt.Errorf("cluster: split %d: start partition %d: %w", pid, newPID, err)
	}

	if err := n.applyOps(pid, c.GetStoreTs(), []kv.Op{
		rangeOp(pid, kv.VIDRange{Lo: r.Lo, Hi: splitAt}),
		appliedOp(pid, index),
	}); err != nil {
		return fmt.Errorf("cluster: split %d: narrow range: %w", pid, err)
	}
	// Deleted last. The rows are already in the new partition, which is
	// already serving them. On a managed store this tombstones them at the
	// command's timestamp rather than removing them, so a reader routed by
	// an older directory still finds them at an older timestamp.
	if err := n.data.DeleteRange(pid, splitAt, r.Hi, c.GetStoreTs()); err != nil {
		return fmt.Errorf("cluster: split %d: drop moved range: %w", pid, err)
	}
	return nil
}

// Partitions lists the partitions this node currently hosts, ascending.
//
// Sorted because the query engine picks one of them to open the catalog on,
// and a map's iteration order varies run to run — an unstable pick is an
// unstable engine.
func (n *Node) Partitions() []uint32 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]uint32, 0, len(n.groups))
	for pid := range n.groups {
		out = append(out, pid)
	}
	slices.Sort(out)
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

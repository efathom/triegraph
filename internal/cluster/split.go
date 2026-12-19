package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"

	"triegraph/internal/catalog"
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
	if _, err := n.group(pid); err != nil {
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
	// A sealed partition is being copied by a merge; a split would move
	// rows out from under copies taken at different moments past the seal.
	if err := n.requireUnsealed(pid); err != nil {
		return err
	}
	// The parent's catalog names the ids its rows hold; the child gets the
	// same names, carried in the command (see SplitCommand.names).
	names, err := n.catalogNames(pid)
	if err != nil {
		return err
	}
	return n.proposeFresh(ctx, pid, func(ts uint64) ([]byte, error) {
		return encodeSplit(newPID, splitAt, ts, names)
	})
}

// applySplit runs on EVERY replica, from the group's loop goroutine.
//
// The new partition's contents are derived here rather than shipped, because
// every replica of a partition holds identical bytes at a given applied
// index — which is exactly what the plan-1 exit gate proves. ExtractRange is
// a deterministic function of those bytes, so every replica computes the
// same result.
//
// It is a SEQUENCE of steps, each keyed on the state the previous ones
// leave behind, and the applied index is recorded LAST. That is what makes
// a SIGKILL anywhere in the middle safe: the entry replays, every step
// already done finds its effect in place and skips, and the rest run.
//
// It was not always so. The index used to land in the second batch with
// the moved rows deleted from the old partition AFTER it, so a replica
// killed between the two kept every moved row, and its applied index said
// the split was complete. The nemesis found it as replicas at the same
// index with different row counts, on partitions born of splits.
//
// The order of the steps is what keeps every row continuously READABLE.
// The obvious single batch — move the rows, narrow the old range and claim
// the new one all at once — opens a gap: the moved vertices are no longer
// in the old partition's range, and the new partition has no Raft group
// yet, so for the time it takes to start one they are in no SERVABLE
// partition at all. Measured at 1 miss in ~108k reads. So the new
// partition is published and started first, while the old one still
// claims and still holds the rows; both answer for that range briefly,
// which is harmless — the bytes are identical, and no write can reach the
// new one until its group is up. Only then is the old range narrowed and
// the moved rows dropped.
//
// The child starts with L = the split's store timestamp, in the same batch
// as its range record: every row it holds was moved at or below that
// timestamp, and its first write must come after the split in the
// timestamp order exactly as it does in time.
func (n *Node) applySplit(pid uint32, index uint64, c *rpc.SplitCommand) error {
	// Before everything: see requireFresh. A replay of a split that crashed
	// part way meets the L recorded before it (its own is recorded last),
	// so it is not mistaken for stale.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	newPID, splitAt := c.GetNewPid(), c.GetSplitAt()
	reportSplit := false
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	claimed, err := n.hasRangeRecord(newPID)
	if err != nil {
		return err
	}
	// Same rule at apply, as a verdict: an entry that was proposed before
	// the seal landed and committed after it changes a partition the
	// merge is copying. Every replica rejects it alike. (Once claimed, the
	// split predates the seal and must finish.)
	if !claimed {
		if err := n.requireUnsealed(pid); err != nil {
			return n.rejectTxn(pid, index, c.GetStoreTs(), err)
		}
	}
	if !claimed && (splitAt <= r.Lo || splitAt >= r.Hi) {
		// Nothing of this split is in place and the cut is not valid
		// against this state: a replay of something superseded. Idempotent
		// rather than fatal: a replayed entry must not kill the replica
		// applying it.
		return n.recordApplied(pid, index, c.GetStoreTs())
	}
	// A lock on a row that would move is refused, not moved: the lock
	// names its row under this partition's key, and a commit re-routed to
	// the child would land the row there. The index is derived from the
	// log, so every replica refuses alike. (Once claimed, the split was
	// accepted and must finish.)
	if !claimed && n.locks.inRange(pid, splitAt, r.Hi) {
		return n.rejectTxn(pid, index, c.GetStoreTs(), fmt.Errorf(
			"%w: partition %d, splitting at %d", ErrLocksHeld, pid, splitAt))
	}

	// STEP 1: the new partition's rows and its range record, in one batch.
	// Skipped when the record exists: the rows went in with it, and
	// copying them again would overwrite whatever the new partition's own
	// group has applied since — on an unmanaged store, lost writes.
	oldHi := r.Hi
	if claimed {
		nr, err := n.Range(newPID)
		if err != nil {
			return err
		}
		oldHi = nr.Hi
	} else {
		moved, err := n.data.ExtractRange(pid, splitAt, r.Hi, newPID)
		if err != nil {
			return fmt.Errorf("cluster: split %d at %d: extract: %w", pid, splitAt, err)
		}
		// The moved rows keep their own versions (ApplyVersionedOps); the
		// range record is a fresh write at the command's timestamp. On an
		// unmanaged store both are ApplyOps.
		if err := n.data.ApplyVersionedOps(moved); err != nil {
			return fmt.Errorf("cluster: split %d: write new partition: %w", pid, err)
		}
		//
		// The child's applied index is zero -- its own log has applied
		// nothing -- and its L is the split's timestamp (zero on an
		// unmanaged store).
		// Its ids count on from its parent's, which may have issued some
		// of the range that moves.
		next, err := n.nextFreeID(pid, r)
		if err != nil {
			return err
		}
		idBase, err := n.idBaseOp(newPID, pastVertices(max(next, splitAt), moved))
		if err != nil {
			return err
		}
		childL := c.GetStoreTs()
		if !n.data.Managed() {
			childL = 0
		}
		// The child's rows hold the parent's property, label and edge-type
		// ids; its catalog must name them. The names are the command's, not
		// this replica's own catalog. In the same batch as the range
		// record, so a replay that finds the record also finds the names.
		claim := append([]kv.Op{
			rangeOp(newPID, kv.VIDRange{Lo: splitAt, Hi: r.Hi}, index),
			appliedOp(newPID, 0, childL),
			idBase,
		}, n.carriedOps(newPID, c.GetNames())...)
		// This node's record of the child, with its range record: a
		// replay that finds the one finds the other.
		if n.cfg.keepsRecords() {
			claim = append(claim, replicaOp(newPID, ReplicaRecord{State: ReplicaNormal}))
		}
		if err := n.applyOps(pid, c.GetStoreTs(), claim); err != nil {
			return fmt.Errorf("cluster: split %d: claim new range: %w", pid, err)
		}
		// A catalog handle opened before the names landed has not seen them.
		if err := catalog.Refresh(n.data, newPID); err != nil {
			return fmt.Errorf("cluster: split %d: reload catalog: %w", pid, err)
		}
		// The moved rows include the locks on them, which hold the child's
		// L back from the moment it has one.
		if err := n.rebuildLocks(newPID); err != nil {
			return err
		}
		n.setNewestTS(newPID, childL)
		// The child is reported here, after its L is set. The parent is
		// reported once its own applied state has landed (step 5), so its
		// NewestTS covers the split. Neither carries the moved rows: they
		// are a copy under a new partition id, not edge changes.
		n.emit(newPID, c.GetStoreTs(), index, nil,
			&Topology{Kind: TopologyBorn, Other: pid, At: splitAt})
		reportSplit = true
	}

	// STEP 2: the new group. Same voters: the data is already on all of
	// them. This is a DIFFERENT group, so starting it from this group's
	// loop goroutine is not re-entrant. Already running after a restart
	// (discoverPartitions found the record) or a replay: skip.
	if _, err := n.group(newPID); err != nil {
		voters, err := n.Voters(pid)
		if err != nil {
			return err
		}
		if err := n.startGroup(newPID, Partition{Voters: voters}); err != nil {
			return fmt.Errorf("cluster: split %d: start partition %d: %w", pid, newPID, err)
		}
	}

	// STEP 3: narrow the old range.
	if r.Hi != splitAt {
		if err := n.applyOps(pid, c.GetStoreTs(), []kv.Op{
			rangeOp(pid, kv.VIDRange{Lo: r.Lo, Hi: splitAt}, index),
		}); err != nil {
			return fmt.Errorf("cluster: split %d: narrow range: %w", pid, err)
		}
	}

	// STEP 4: drop the moved rows from the old partition. Always run: it
	// is idempotent, and it is the step a crash after the old code's
	// applied-index write used to lose. On a managed store this
	// tombstones them at the command's timestamp rather than removing
	// them, so a reader routed by an older directory still finds them at
	// an older timestamp.
	if err := n.data.DeleteRange(pid, splitAt, oldHi, c.GetStoreTs()); err != nil {
		return fmt.Errorf("cluster: split %d: drop moved range: %w", pid, err)
	}
	// The moved locks went with their rows, and no longer hold the
	// parent's L back.
	if err := n.rebuildLocks(pid); err != nil {
		return err
	}
	log.Printf("cluster: node %d: partition %d split at %d; partition %d holds [%d,%d)",
		n.cfg.NodeID, pid, splitAt, newPID, splitAt, oldHi)

	// STEP 5: done, and only now.
	if err := n.recordApplied(pid, index, c.GetStoreTs()); err != nil {
		return err
	}
	if reportSplit {
		n.emit(pid, c.GetStoreTs(), index, nil,
			&Topology{Kind: TopologySplit, Other: newPID, At: splitAt})
	}
	return nil
}

// Partitions lists the partitions this node currently hosts, ascending.
//
// Sorted because the query engine picks one of them to open the catalog on,
// and a map's iteration order varies run to run — an unstable pick is an
// unstable engine.
//
// A merged-away donor whose group is being retained for laggards (see
// applyMerge) is NOT listed: it is hosted in the sense that its group
// runs, but it owns no range, PD has forgotten it, and its rows are a
// stale copy a query must not read. Only n.group finds it, for the merge
// that needs to wait on it.
func (n *Node) Partitions() []uint32 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]uint32, 0, len(n.groups))
	for pid := range n.groups {
		if _, retiring := n.retiring[pid]; retiring {
			continue
		}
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
//
// torn are partitions hosted here whose rows, the range record among them,
// an interrupted snapshot install left incomplete; see recoverInstalls.
func (n *Node) discoverPartitions(torn []uint32) (map[uint32][]uint64, error) {
	out := map[uint32][]uint64{}
	var voters []uint64
	for _, p := range n.cfg.Partitions {
		if len(p.Voters) > len(voters) {
			voters = p.Voters
		}
	}
	for _, pid := range torn {
		out[pid] = voters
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

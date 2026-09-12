package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// ErrNotAdjacent means the two partitions' ranges do not abut.
var ErrNotAdjacent = errors.New("cluster: partitions are not adjacent")

// Merge absorbs `from` into `into`. The two ranges must abut.
//
// The command replicates in the ACCEPTOR's log, so the acceptor's replicas
// agree on when the absorbed rows appeared.
func (n *Node) Merge(ctx context.Context, into, from uint32) error {
	if into == from {
		return fmt.Errorf("%w: cannot merge partition %d into itself", ErrBadSplit, into)
	}
	g, err := n.group(into)
	if err != nil {
		return err
	}
	if _, err := n.group(from); err != nil {
		return fmt.Errorf("cluster: donor partition %d: %w", from, err)
	}
	a, err := n.Range(into)
	if err != nil {
		return err
	}
	b, err := n.Range(from)
	if err != nil {
		return err
	}
	// Merging across a gap would produce a partition claiming ids it does
	// not hold. Coverage would still pass, and every read of the gap would
	// return nothing instead of failing.
	if !a.Adjacent(b) {
		return fmt.Errorf("%w: %d holds [%d,%d), %d holds [%d,%d)",
			ErrNotAdjacent, into, a.Lo, a.Hi, from, b.Lo, b.Hi)
	}
	ts, err := n.commitTS(ctx, into)
	if err != nil {
		return err
	}
	cmd, err := encodeMerge(from, ts)
	if err != nil {
		return err
	}
	return g.ProposeWait(ctx, cmd)
}

// applyMerge runs on every replica of the ACCEPTOR.
//
// The donor's group is stopped BEFORE its rows are absorbed. Split has no
// equivalent step because the new partition does not exist yet; here the
// donor is live, and a write landing in it after the copy would be lost.
//
// As applySplit: a sequence of steps keyed on state, applied index last,
// so a SIGKILL anywhere replays to the same end. The donor's range record
// is the pivot: while it exists nothing has been absorbed; once it is gone
// the acceptor holds the rows and what remains is to drop the donor's
// keyspace and log, which a crash used to skip for good.
func (n *Node) applyMerge(pid uint32, index uint64, c *rpc.MergeCommand) error {
	from := c.GetFromPid()
	donorHasRecord, err := n.hasRangeRecord(from)
	if err != nil {
		return err
	}
	if donorHasRecord {
		a, err := n.Range(pid)
		if err != nil {
			return err
		}
		b, err := n.Range(from)
		if err != nil {
			return err
		}
		if from == pid || !a.Adjacent(b) || b.Empty() {
			// Not valid against this state. Idempotent rather than fatal:
			// a replayed entry must not kill the replica.
			return n.recordApplied(pid, index, c.GetStoreTs())
		}

		n.stopGroup(from)

		moved, err := n.data.ExtractRange(from, b.Lo, b.Hi, pid)
		if err != nil {
			return fmt.Errorf("cluster: merge %d into %d: extract: %w", from, pid, err)
		}
		widened := kv.VIDRange{Lo: min(a.Lo, b.Lo), Hi: max(a.Hi, b.Hi)}
		// The moved rows keep their own versions; the bookkeeping is a
		// fresh write at the command's timestamp, and the donor's record
		// goes in the same batch as the acceptor's new range, so the two
		// never both claim the donor's slice.
		if err := n.data.ApplyVersionedOps(moved); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: write: %w", from, pid, err)
		}
		if err := n.applyOps(pid, c.GetStoreTs(), []kv.Op{
			rangeOp(pid, widened),
			{Key: kv.PartitionRangeKey(from), Delete: true},
		}); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: bookkeeping: %w", from, pid, err)
		}
		log.Printf("cluster: node %d: partition %d absorbed partition %d; now holds [%d,%d)",
			n.cfg.NodeID, pid, from, widened.Lo, widened.Hi)
	} else if from == pid {
		return n.recordApplied(pid, index, c.GetStoreTs())
	}

	// The donor's keyspace goes only after the acceptor's copy commits,
	// and its group with it. Both idempotent; both re-run on a replay.
	n.stopGroup(from)
	if err := n.data.DropPrefix(kv.PartitionPrefix(from)); err != nil {
		return fmt.Errorf("cluster: merge: drop partition %d: %w", from, err)
	}
	// And its Raft log, which is dead weight in raftdb from here.
	if err := n.raft.DropGroup(uint64(from)); err != nil {
		return fmt.Errorf("cluster: merge: drop raft group %d: %w", from, err)
	}
	return n.recordApplied(pid, index, c.GetStoreTs())
}

// stopGroup halts and forgets a partition's Raft group.
func (n *Node) stopGroup(pid uint32) {
	n.mu.Lock()
	g, ok := n.groups[pid]
	delete(n.groups, pid)
	n.mu.Unlock()
	if ok {
		g.Stop()
	}
}

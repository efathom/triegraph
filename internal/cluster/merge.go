package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"time"

	"go.etcd.io/raft/v3"

	"triegraph/internal/catalog"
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
	if _, err := n.group(into); err != nil {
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
	// An acceptor that is itself sealed is someone else's donor: rows
	// absorbed into it now would be lost when it is retired.
	if err := n.requireUnsealed(into); err != nil {
		return err
	}
	// Before sealing the donor: a refusal here must leave it writable, and
	// this is the ONLY place the clash is judged. Apply reads no local
	// catalog (replicas' catalogs can differ), so it must not decide.
	conflicts, err := catalog.Conflicts(n.data, from, into)
	if err != nil {
		return err
	}
	if len(conflicts) > 0 {
		return fmt.Errorf("%w: merging %d into %d: %s", ErrCatalogClash, from, into, conflicts[0])
	}
	names, err := n.catalogNames(from)
	if err != nil {
		return err
	}
	// From here until the merge applies, this node must not allocate an id
	// the donor's rows already use on the acceptor.
	entries := make([]catalog.Entry, 0, len(names))
	for _, nm := range names {
		entries = append(entries, catalog.Entry{NS: uint8(nm.GetNs()), ID: uint16(nm.GetId())})
	}
	acc, err := catalog.Open(n.data, into)
	if err != nil {
		return err
	}
	acc.Reserve(entries)
	// Seal the donor FIRST, in the donor's own log. Every acceptor replica
	// then copies the donor as of that point and not as of whatever its
	// local donor copy happened to have applied -- see MergeCommand.
	sealIndex, err := n.seal(ctx, from)
	if err != nil {
		return err
	}
	return n.proposeFresh(ctx, into, func(ts uint64) ([]byte, error) {
		return encodeMerge(from, sealIndex, ts, names)
	})
}

// ErrCatalogClash means the two partitions' catalogs give the same id
// different names. Rows hold ids, not names, so absorbing the donor's rows
// would make them read as whatever the acceptor calls that id: a property
// silently becoming another one. Merging them would need every moved row
// rewritten, which a merge does not do, so it is refused.
var ErrCatalogClash = errors.New("cluster: the partitions' catalogs name the same id differently")

// ErrSealed means the partition is closed to writes: it is being merged
// away. The text is what pd.IsStaleRoute keys on, so a client re-routes.
var ErrSealed = errors.New("cluster: partition is sealed for a merge; " +
	"the write is outside this partition's range now")

// seal closes a partition to writes and returns the log index of the seal.
// Idempotent: a partition already sealed returns the index it has.
func (n *Node) seal(ctx context.Context, pid uint32) (uint64, error) {
	if idx, sealed, err := n.sealIndex(pid); err != nil || sealed {
		return idx, err
	}
	// The donor may have no leader yet -- it was born by a split moments
	// ago, and this node is the acceptor's leader, not necessarily the
	// donor's. raft drops a proposal made with no leader to forward it
	// to; that is transient, and the merge is worth waiting for. Each
	// attempt takes its own timestamp (proposeFresh), so a dropped
	// proposal's stamp is never reused after other writes have passed it.
	for {
		err := n.proposeFresh(ctx, pid, encodeSeal)
		if err == nil {
			break
		}
		if !errors.Is(err, raft.ErrProposalDropped) {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("cluster: seal partition %d: %w", pid, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	idx, sealed, err := n.sealIndex(pid)
	if err != nil {
		return 0, err
	}
	if !sealed {
		return 0, fmt.Errorf("cluster: partition %d: seal applied but not recorded", pid)
	}
	return idx, nil
}

// applySeal records the seal and its index. From here every write and
// transactional step on this partition is rejected -- replicated state, so
// every replica rejects the same entries.
func (n *Node) applySeal(pid uint32, index uint64, c *rpc.SealCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	return n.landApplied(pid, index, c.GetStoreTs(), []kv.Op{
		{Key: kv.PartitionSealedKey(pid), Val: b[:]},
	})
}

// sealIndex reports whether the partition is sealed and at which index.
func (n *Node) sealIndex(pid uint32) (uint64, bool, error) {
	var idx uint64
	var sealed bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.PartitionSealedKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(v) != 8 {
			return fmt.Errorf("cluster: partition %d seal record is %d bytes, want 8", pid, len(v))
		}
		idx, sealed = binary.BigEndian.Uint64(v), true
		return nil
	})
	return idx, sealed, err
}

func (n *Node) requireUnsealed(pid uint32) error {
	if _, sealed, err := n.sealIndex(pid); err != nil {
		return err
	} else if sealed {
		return fmt.Errorf("%w: partition %d", ErrSealed, pid)
	}
	return nil
}

// DefaultDonorRetention is Config.DonorRetention's default: how long the
// donor's group, log and rows are KEPT on every replica after the merge,
// so a lagging acceptor replica can still catch its own donor copy up to
// the seal from the donor's peers.
const DefaultDonorRetention = 5 * time.Minute

// mergeDonorWait is how long an acceptor replica's apply loop waits for its
// LOCAL donor copy to reach the seal before giving up. It must be far
// SHORTER than DonorRetention: the wait races nothing while the donor's
// peers are still alive (retention), and blocking the apply loop for the
// whole retention -- as it once did, using donorRetention here -- froze the
// acceptor partition for minutes and, when the wait equalled retention,
// lost the race against the very peers it needed. A few-entry catch-up from
// a live donor leader is sub-second; 30s is generous slack for a loaded or
// -race run.
const mergeDonorWait = 30 * time.Second

func (n *Node) donorRetention() time.Duration {
	if n.cfg.DonorRetention > 0 {
		return n.cfg.DonorRetention
	}
	return DefaultDonorRetention
}

// applyMerge runs on every replica of the ACCEPTOR.
//
// The donor is sealed before the merge is proposed, and every acceptor
// replica waits for its OWN copy of the donor to apply through the seal
// before copying it (see MergeCommand.seal_index). That copy catches up
// from the donor's peers -- which is why the donor's group is NOT stopped
// here. A replica that applied this merge keeps its donor group, log and
// rows for DonorRetention, sealed and serving nothing but replication, so
// a replica that is behind still has peers to catch up from. Stopped and
// dropped at apply time, as it first was, the donor vanished the moment
// the fastest replicas applied the merge; a replica that reached the
// merge entry later found its donor copy with no peers left, waited for a
// seal that could never arrive, and stopped applying for good -- twenty-
// five minutes of a thirty-minute run, one replica of one partition.
//
// The wait is bounded by the same retention. A replica that cannot bring
// its donor up in that time has lost the donor's log -- its peers have
// retired it -- and cannot apply this merge from local state at all. It
// stops its group rather than copy a stale donor, and recovers when the
// leader's next snapshot of the acceptor carries the merged rows.
//
// As applySplit: a sequence of steps keyed on state, applied index last,
// so a SIGKILL anywhere replays to the same end. The donor's range record
// is the pivot: while it exists nothing has been absorbed; once it is gone
// the acceptor holds the rows.
func (n *Node) applyMerge(pid uint32, index uint64, c *rpc.MergeCommand) error {
	// Before everything, the wait for the donor's seal included: a stale
	// merge must not park the acceptor's apply loop for a copy it will not
	// make. See requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	from := c.GetFromPid()
	reportMerge := false
	donorHasRecord, err := n.hasRangeRecord(from)
	if err != nil {
		return err
	}
	if donorHasRecord {
		// A sealed acceptor is a donor elsewhere; absorbing into it is
		// rejected as a verdict, on every replica alike.
		if err := n.requireUnsealed(pid); err != nil {
			return n.rejectTxn(pid, index, c.GetStoreTs(), err)
		}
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

		// The local donor copy must have applied through the seal. Its
		// group is still running here (the record exists), and applies
		// from its own loop, so waiting on it from this one is safe.
		if dg, err := n.group(from); err == nil && c.GetSealIndex() > 0 {
			wctx, cancel := context.WithTimeout(context.Background(), mergeDonorWait)
			appliedBefore := dg.AppliedIndex()
			err := dg.WaitApplied(wctx, c.GetSealIndex())
			cancel()
			driftLog("[DEBUG-drift] node %d: merge %d->%d: seal=%d donor applied before wait=%d after wait=%d",
				n.cfg.NodeID, from, pid, c.GetSealIndex(), appliedBefore, dg.AppliedIndex())
			if err != nil {
				return fmt.Errorf("cluster: merge %d into %d: the local copy of the donor did not reach "+
					"its seal at %d within %s (at %d): %w",
					from, pid, c.GetSealIndex(), mergeDonorWait, dg.AppliedIndex(), err)
			}
		}

		moved, err := n.data.ExtractRange(from, b.Lo, b.Hi, pid)
		if err != nil {
			return fmt.Errorf("cluster: merge %d into %d: extract: %w", from, pid, err)
		}
		if dg, gerr := n.group(from); gerr == nil {
			driftLog("[DEBUG-drift] node %d: merge %d->%d: extracted %d rows, donor applied now=%d",
				n.cfg.NodeID, from, pid, len(moved), dg.AppliedIndex())
		}
		widened := kv.VIDRange{Lo: min(a.Lo, b.Lo), Hi: max(a.Hi, b.Hi)}
		// The moved rows keep their own versions; the bookkeeping is a
		// fresh write at the command's timestamp, and the donor's record
		// goes in the same batch as the acceptor's new range, so the two
		// never both claim the donor's slice.
		if err := n.data.ApplyVersionedOps(moved); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: write: %w", from, pid, err)
		}
		// The moved rows carry the donor's ids: the acceptor names them too,
		// from the command's names (the proposer found no clash).
		if err := n.applyOps(pid, c.GetStoreTs(), append([]kv.Op{
			rangeOp(pid, widened, index),
			{Key: kv.PartitionRangeKey(from), Delete: true},
		}, n.carriedOps(pid, c.GetNames())...)); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: bookkeeping: %w", from, pid, err)
		}
		if err := catalog.Refresh(n.data, pid); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: reload catalog: %w", from, pid, err)
		}
		reportMerge = true
		log.Printf("cluster: node %d: partition %d absorbed partition %d; now holds [%d,%d)",
			n.cfg.NodeID, pid, from, widened.Lo, widened.Hi)
	} else if from == pid {
		return n.recordApplied(pid, index, c.GetStoreTs())
	}

	// The donor's group, rows and log outlive the merge by the retention
	// window, for laggards. Then they go.
	n.scheduleRetire(from)
	if err := n.recordApplied(pid, index, c.GetStoreTs()); err != nil {
		return err
	}
	if reportMerge {
		// Topology only: the moved rows are a copy under the acceptor's id,
		// not edge changes. Reported here because recordApplied is the
		// write that advances the acceptor's L, so NewestTS covers the
		// merge. The donor applied nothing of its own: its L is unchanged.
		n.emit(pid, c.GetStoreTs(), index, nil, &Topology{Kind: TopologyMergedFrom, Other: from})
		n.emit(from, c.GetStoreTs(), index, nil, &Topology{Kind: TopologyMergedInto, Other: pid})
	}
	return nil
}

// scheduleRetire arranges for a merged-away donor to be dropped after the
// retention window. Idempotent: a replay of the merge does not reset the
// clock.
func (n *Node) scheduleRetire(from uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.retiring == nil {
		n.retiring = map[uint32]*time.Timer{}
	}
	if _, pending := n.retiring[from]; pending {
		return
	}
	n.retiring[from] = time.AfterFunc(n.donorRetention(), func() {
		n.mu.Lock()
		delete(n.retiring, from)
		n.mu.Unlock()
		if err := n.retireDonor(from); err != nil {
			log.Printf("cluster: node %d: retire merged-away partition %d: %v", n.cfg.NodeID, from, err)
		}
	})
}

// retireDonor stops a merged-away partition's group and drops its rows
// and log. Idempotent. Refused while the partition still has a range
// record: that is a live partition, whatever else is true of it.
//
// A durable tombstone is written FIRST, in its own batch, and it outlives
// the drop: it lives under the reserved meta partition, not under the
// partition's prefix. Without it a merged-away partition that is in the
// static config (a base partition the nemesis merged) is started fresh at
// the next Open -- empty raftdb, so a brand-new 6-voter bootstrap -- and
// the cluster's surviving replicas, still leading that group id at a high
// index, heartbeat a commit the fresh node's log does not have, which
// panics etcd/raft. The tombstone makes the retirement survive a restart
// so the group is never resurrected.
func (n *Node) retireDonor(from uint32) error {
	if has, err := n.hasRangeRecord(from); err != nil || has {
		return err
	}
	if err := n.markRetired(from); err != nil {
		return fmt.Errorf("mark retired: %w", err)
	}
	n.stopGroup(from)
	if err := n.data.DropPrefix(kv.PartitionPrefix(from)); err != nil {
		return fmt.Errorf("drop rows: %w", err)
	}
	n.forgetNewestTS(from)
	if err := n.raft.DropGroup(uint64(from)); err != nil {
		return fmt.Errorf("drop raft log: %w", err)
	}
	log.Printf("cluster: node %d: retired merged-away partition %d", n.cfg.NodeID, from)
	return nil
}

// markRetired writes the durable retirement tombstone for pid. Written
// with SetAuto so it lands whether or not the store is managed; it is a
// blind single-key write under the meta partition, not a graph mutation.
func (n *Node) markRetired(pid uint32) error {
	return n.data.SetAuto(kv.RetiredKey(pid), nil)
}

// isRetired reports whether this node has a retirement tombstone for pid.
func (n *Node) isRetired(pid uint32) (bool, error) {
	var found bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, err := x.Get(kv.RetiredKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	})
	return found, err
}

// dropLeftoverDonors retires every merged-away donor this replica still
// holds: a sealed partition with no range record. Run at open, where no
// group of theirs is started.
func (n *Node) dropLeftoverDonors() error {
	var sealed []uint32
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(k, _ []byte) error {
			if len(k) == kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagSealed {
				sealed = append(sealed, kv.PartitionOf(k))
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	for _, pid := range sealed {
		if err := n.retireDonor(pid); err != nil {
			return fmt.Errorf("cluster: leftover donor %d: %w", pid, err)
		}
	}
	return nil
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

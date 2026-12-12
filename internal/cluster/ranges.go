package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"triegraph/internal/kv"
)

// ErrOutOfRange means a write was routed to a partition that no longer owns
// the vertex — the caller acted on a directory this partition has moved past.
// It is RETRYABLE: refresh the directory and route again.
var ErrOutOfRange = errors.New("cluster: vertex is outside this partition's range")

// ReadBarrierTimeout bounds one linearizable read barrier.
//
// Five seconds is several election timeouts at the default tick, so a
// barrier that fails has met something worse than an ordinary leader
// change.
const ReadBarrierTimeout = 5 * time.Second

// NextVertexID allocates a vertex id for a partition this node leads.
//
// It reads the partition's own range record rather than taking a range from
// the caller: the caller would have to get it from PD, and a stale range
// there produces a vid in the wrong partition — the exact failure this
// exists to prevent. The range record is written by adoption, split and
// merge, and is the partition's own account of what it owns.
//
// Read inside the write, so the record is one of the batch's checked reads:
// a split or merge applying between this replica's simulation and the
// entry's apply conflicts the allocation and it is re-run against the new
// range. And on a cluster of more than one partition, a partition with NO
// record yet is refused (ErrNoRange): it has not adopted its range from PD,
// and "holds everything" would hand out ids from the bottom of the keyspace
// that belong to another partition, which allocates the same ids itself.
// Adoption follows on the next heartbeat.
func (n *Node) NextVertexID(ctx context.Context, pid uint32) (uint64, error) {
	var vid uint64
	alloc := func(x *kv.Txn) error {
		r := kv.FullRange()
		v, err := x.Get(kv.PartitionRangeKey(pid))
		switch {
		case errors.Is(err, kv.ErrNotFound):
			if len(n.cfg.Partitions) > 1 {
				return fmt.Errorf("%w: partition %d", ErrNoRange, pid)
			}
			// The cluster's only partition owns everything until a split
			// records both halves.
		case err != nil:
			return err
		case len(v) != 16 && len(v) != 24:
			return fmt.Errorf("cluster: partition %d range record is %d bytes, want 16 or 24", pid, len(v))
		default:
			r = kv.VIDRange{Lo: binary.BigEndian.Uint64(v[0:8]), Hi: binary.BigEndian.Uint64(v[8:16])}
		}
		vid, err = x.NextVertexIDIn(pid, r)
		return err
	}
	for {
		err := n.Write(ctx, pid, alloc)
		// An allocation that may have landed is simply made again: the id
		// nobody heard of is a gap, as an aborted transaction's is.
		if !errors.Is(err, ErrOutcomeUnknown) || ctx.Err() != nil {
			return vid, err
		}
	}
}

// idBaseOp records where pid's vertex-id counter counts from after a split
// or a merge gave it ids it did not issue: next, the first id free.
func (n *Node) idBaseOp(pid uint32, next uint64) (kv.Op, error) {
	var count uint64
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		c, err := x.VertexCount(pid)
		count = c
		return err
	})
	return kv.Op{Key: kv.VertexIDBaseKey(pid), Val: kv.EncodeVertexIDBase(next, count)}, err
}

// nextFreeID is the next id pid would issue, holding r.
func (n *Node) nextFreeID(pid uint32, r kv.VIDRange) (next uint64, err error) {
	err = n.data.ViewAt(0, func(x *kv.Txn) error {
		next, _, err = x.NextFreeVertexID(pid, r)
		return err
	})
	return next, err
}

// pastVertices is next, raised above every vertex among ops, which come
// newest version first per key: a vertex can be there without its id having
// come from the counter, as a bulk load's can.
//
// A deleted vertex does not count. Its rows are still among ops on a
// replica that has not compacted them away and not on one that has, and
// every replica must come to the same answer.
func pastVertices(next uint64, ops []kv.Op) uint64 {
	deleted := map[uint64]bool{}
	for _, op := range ops {
		if len(op.Key) != kv.HdrLen+8 || kv.Tag(op.Key[kv.PIDLen]) != kv.TagVertexStub {
			continue
		}
		vid, ok := kv.OwnerVID(op.Key)
		if !ok || vid < next || vid == ^uint64(0) || deleted[vid] {
			continue
		}
		if op.Delete {
			deleted[vid] = true
			continue
		}
		next = vid + 1
	}
	return next
}

// ReadBarrier blocks until this node has applied everything the group had
// committed when the barrier was issued.
//
// raftx.ReadIndexWait answers with an index and stops there — its own doc
// says waiting for the local applied index to reach it is the state
// machine's job, and this is the state machine. Without this a "snapshot"
// read means whatever the replica that answered happens to hold, which is
// not what snapshot isolation promises: a replica that has not applied a
// commit at or below the read timestamp silently omits it.
//
// The cost is one raft round trip per read. That is the price of a
// linearizable barrier and it is what TiKV pays for the same guarantee.
//
// The barrier is bounded by ReadBarrierTimeout rather than by the caller's
// whole context. raft DROPS read requests when there is no leader and a
// leader that has lost quorum stops answering, both without an error — so an
// unbounded wait turns a momentarily leaderless partition into a hang for
// however long the caller was willing to wait. Failing fast lets the caller
// retry against a directory that may have moved on.
func (n *Node) ReadBarrier(ctx context.Context, pid uint32) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	bctx, cancel := context.WithTimeout(ctx, ReadBarrierTimeout)
	defer cancel()

	idx, err := g.ReadIndexWait(bctx)
	if err != nil {
		return fmt.Errorf("cluster: read barrier on partition %d: %w", pid, err)
	}

	// The RAFT-log applied index, not the data store's. The data index
	// advances only when a data command applies, so it lags whenever the
	// newest committed entries are raft's own — the empty entry a leader
	// appends on election, or a conf change — and a barrier compared
	// against it waits for an index that never arrives. Measured:
	// "partition 1 applied 116, waiting for 117" on a healthy cluster
	// whose entry 117 was an election no-op.
	//
	// WaitApplied blocks on the apply loop rather than polling it, so a
	// barrier costs no 2ms round-up and no wakeups while it waits.
	if err := g.WaitApplied(bctx, idx); err != nil {
		return fmt.Errorf("cluster: partition %d applied %d, waiting for %d: %w",
			pid, g.AppliedIndex(), idx, err)
	}
	return nil
}

// Range reports the vertex-id range a partition owns.
//
// An absent record means the whole keyspace. That is the state every cluster
// starts in, and defaulting to "all" rather than "none" is what lets a
// pre-split store keep working with no migration.
func (n *Node) Range(pid uint32) (kv.VIDRange, error) {
	r, _, err := n.rangeRecord(pid)
	return r, err
}

// rangeRecord is Range with the log index at which the record was last
// written by a split or merge: the partition's TOPOLOGY index. Zero for an
// absent record and for one written by SetRange (adoption), which is not
// a topology change. PD compares it against the last one it acted on, so
// a leader whose apply is behind its own log -- parked in a merge's wait,
// or deposed and not yet told -- cannot report a range PD has already
// moved past and have it taken as news.
func (n *Node) rangeRecord(pid uint32) (kv.VIDRange, uint64, error) {
	var r kv.VIDRange
	var idx uint64
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		var err error
		r, idx, err = readRange(x, pid)
		return err
	})
	return r, idx, err
}

// readRange is rangeRecord inside a read transaction, for a caller that
// needs the range and the rows it covers as of one moment.
func readRange(x *kv.Txn, pid uint32) (r kv.VIDRange, idx uint64, err error) {
	v, err := x.Get(kv.PartitionRangeKey(pid))
	if errors.Is(err, kv.ErrNotFound) {
		return kv.FullRange(), 0, nil
	}
	if err != nil {
		return r, 0, err
	}
	if len(v) != 16 && len(v) != 24 {
		return r, 0, fmt.Errorf("cluster: partition %d range record is %d bytes, want 16 or 24", pid, len(v))
	}
	r = kv.VIDRange{
		Lo: binary.BigEndian.Uint64(v[0:8]),
		Hi: binary.BigEndian.Uint64(v[8:16]),
	}
	if len(v) == 24 {
		idx = binary.BigEndian.Uint64(v[16:24])
	}
	return r, idx, nil
}

// hasRangeRecord reports whether the partition's range has ever been
// written, as opposed to Range's "everything" default for an absent one.
func (n *Node) hasRangeRecord(pid uint32) (bool, error) {
	var has bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, err := x.Get(kv.PartitionRangeKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		has = err == nil
		return err
	})
	return has, err
}

// rangeOp is the op that records a partition's range, so a caller can put it
// in the SAME batch as the data whose ownership it describes. index is the
// log index of the split or merge writing it (see rangeRecord); 0 for a
// range set by adoption.
func rangeOp(pid uint32, r kv.VIDRange, index uint64) kv.Op {
	var b [24]byte
	binary.BigEndian.PutUint64(b[0:8], r.Lo)
	binary.BigEndian.PutUint64(b[8:16], r.Hi)
	binary.BigEndian.PutUint64(b[16:24], index)
	return kv.Op{Key: kv.PartitionRangeKey(pid), Val: b[:]}
}

// checkRange refuses a batch that touches a vertex this partition does not
// own.
//
// It runs on the ops Simulate produced, BEFORE anything is proposed, so a
// refused write commits nothing. Rows with no owning vertex — the id
// counter, the applied index, the range record itself — are never checked:
// they belong to the partition, not to a vertex.
func checkRange(pid uint32, r kv.VIDRange, ops []kv.Op) error {
	if r == kv.FullRange() {
		return nil
	}
	for _, op := range ops {
		vid, ok := kv.OwnerVID(op.Key)
		if !ok {
			continue
		}
		if !r.Contains(vid) {
			return outOfRange(pid, r, vid)
		}
	}
	return nil
}

func outOfRange(pid uint32, r kv.VIDRange, vid uint64) error {
	return fmt.Errorf("%w: vertex %d, partition %d holds [%d,%d)", ErrOutOfRange, vid, pid, r.Lo, r.Hi)
}

// SetRange replicates a partition's ownership range.
//
// Production narrows a range only as part of a split, so this is the only
// way to give a cluster that starts with several partitions the ranges it
// should have had. It is deliberately not part of Open: a node's config says
// which partitions it hosts, not which slice of the keyspace each holds —
// that is PD's to decide, and PD is not necessarily running yet.
func (n *Node) SetRange(ctx context.Context, pid uint32, r kv.VIDRange) error {
	return n.proposeFresh(ctx, pid, func(ts uint64) ([]byte, error) {
		return encodeBatch(pid, []kv.Op{rangeOp(pid, r, 0)}, ts)
	})
}

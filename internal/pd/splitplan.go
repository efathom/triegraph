package pd

import (
	"slices"
	"sort"

	"triegraph/internal/rpc"
)

// SplitPoint chooses where to cut a partition.
//
// The midpoint of the partition's RANGE, not of its data. Spec §5.5 asks for
// the median src "from stats" and there are no such stats: PD sees a size
// and a range, nothing about how ids are distributed inside it.
//
// So this is right when ids are dense and wrong when they are sparse — a
// partition holding 1..1000 and 10^18 cuts into a full half and an empty
// one. That is survivable: an empty partition merges back on the next pass.
// The real answer is a sampled median from the ingest-side histogram, which
// does not exist yet.
func SplitPoint(p PartitionMeta) (uint64, bool) {
	r := p.Range
	if r.Hi-r.Lo < 2 {
		return 0, false // nothing to cut
	}
	mid := r.Lo + (r.Hi-r.Lo)/2
	if mid <= r.Lo || mid >= r.Hi {
		return 0, false
	}
	return mid, true
}

// planSplitLocked emits a SPLIT for the first partition over the threshold.
//
// It takes no store budget: a split moves no data between machines, so it
// does not consume the per-store move allowance the replica planner rations.
// What limits it is `inflight` — one operator per partition at a time.
func (s *Scheduler) planSplitLocked(d *Directory) []*rpc.Operator {
	if s.cfg.NoSplit {
		return nil
	}
	for _, pid := range sortedPartitions(d) {
		if _, busy := s.inflight[pid]; busy {
			continue
		}
		p := d.Partitions[pid]
		if sizeOf(d, p) < s.cfg.SplitSize {
			continue
		}
		if op := s.splitOpLocked(d, p); op != nil {
			return []*rpc.Operator{op}
		}
	}
	return nil
}

// splitOpLocked builds the SPLIT for one partition, or nil when it cannot
// be cut or PD has no id to give the new half.
func (s *Scheduler) splitOpLocked(d *Directory, p PartitionMeta) *rpc.Operator {
	if s.addingLocked(p.ID) {
		return nil
	}
	at, ok := SplitPoint(p)
	if !ok {
		return nil
	}
	// PD allocates the id: a store inventing one would collide with
	// another store's split, and ids must never be reused. The directory
	// here is a clone whose NextPID moves only when a split is REPORTED,
	// so an id handed to an operator still in flight is not yet taken in
	// it: two Plan calls in a row saw the same id and two stores created
	// the same partition. Ids already given to in-flight splits are
	// skipped past.
	newPID := d.NextPID
	for _, f := range s.inflight {
		if f.op.GetKind() == rpc.Operator_SPLIT && f.op.GetNewPartitionId() >= newPID {
			newPID = f.op.GetNewPartitionId() + 1
		}
	}
	if newPID == 0 {
		return nil
	}
	d.NextPID = newPID + 1
	return &rpc.Operator{
		Kind: rpc.Operator_SPLIT, PartitionId: p.ID,
		NewPartitionId: newPID, SplitAt: at, ConfVer: p.ConfVer,
		Target: p.Leader,
	}
}

// planMergeLocked folds two small adjacent partitions together.
//
// The union is checked against the SPLIT threshold, not the merge one.
// Without that check a partition at the boundary splits, its halves fall
// under the merge threshold, they merge, and the cluster oscillates forever.
func (s *Scheduler) planMergeLocked(d *Directory) []*rpc.Operator {
	if s.cfg.NoMerge {
		return nil
	}
	ps := make([]PartitionMeta, 0, len(d.Partitions))
	for _, p := range d.Partitions {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i].Range.Lo < ps[j].Range.Lo })

	for i := 1; i < len(ps); i++ {
		a, b := ps[i-1], ps[i]
		if _, busy := s.inflight[a.ID]; busy {
			continue
		}
		if _, busy := s.inflight[b.ID]; busy {
			continue
		}
		if s.addingLocked(a.ID) || s.addingLocked(b.ID) ||
			placeholderListed(d, a.ID) || placeholderListed(d, b.ID) {
			continue
		}
		// An empty range is degenerate — a partition that holds nothing.
		// Two of them are trivially "adjacent" at zero, and merging them
		// would be a lot of machinery for no data.
		if a.Range.Empty() || b.Range.Empty() || !a.Range.Adjacent(b.Range) {
			continue
		}
		sa, sb := sizeOf(d, a), sizeOf(d, b)
		if sa >= s.cfg.MergeSize || sb >= s.cfg.MergeSize {
			continue
		}
		if sa+sb >= s.cfg.SplitSize {
			continue // would have to be split straight back apart
		}
		return []*rpc.Operator{{
			Kind: rpc.Operator_MERGE, PartitionId: a.ID,
			Source: uint64(b.ID), ConfVer: a.ConfVer, Target: a.Leader,
		}}
	}
	return nil
}

// sizeOf is a partition's size as its LEADER reports it.
//
// Only the leader's number: every replica reports its own, and a follower
// midway through a snapshot install looks like a partition that shrank.
func sizeOf(d *Directory, p PartitionMeta) uint64 {
	if st, ok := d.Stores[p.Leader]; ok {
		return st.PartitionBytes[p.ID]
	}
	return 0
}

// placeholderListed reports whether a store not retired lists pid as a
// placeholder. Such a partition is not merged: merged away, its
// placeholder's range would overlap the acceptor's on that store, and
// refuse the acceptor's every CREATE_REPLICA there until the store drops
// it (cluster's checkPlaceholders).
func placeholderListed(d *Directory, pid uint32) bool {
	for _, st := range d.Stores {
		if st.Explicit != StoreTombstone && slices.Contains(st.Placeholders, pid) {
			return true
		}
	}
	return false
}

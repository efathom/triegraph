package pd

import (
	"errors"
	"fmt"
	"sort"

	"triegraph/internal/kv"
)

var (
	ErrNoRoute      = errors.New("pd: no partition holds that vertex")
	ErrRangeOverlap = errors.New("pd: partition ranges overlap")
	ErrRangeGap     = errors.New("pd: partition ranges leave a gap")
	ErrNotAdjacent  = errors.New("pd: partitions are not adjacent")
)

// Route reports which partition holds a vertex.
//
// An unroutable vertex is an ERROR, never a default. Returning "the first
// partition" would write it somewhere arbitrary, and the row would then be
// invisible to every reader that routed correctly.
func (d *Directory) Route(vid uint64) (PartitionMeta, error) {
	for _, pid := range sortedPartitions(d) {
		if p := d.Partitions[pid]; p.Range.Contains(vid) {
			return p, nil
		}
	}
	return PartitionMeta{}, fmt.Errorf("%w: %d", ErrNoRoute, vid)
}

// Coverage checks the invariant every split and merge must preserve: the
// ranges tile the keyspace exactly — no overlap, no gap.
//
// It is cheap and it is checked before any directory update commits, because
// a directory that violates it is not something a later operation repairs;
// it is a cluster where some vertices have two homes and others none.
func (d *Directory) Coverage() error {
	if len(d.Partitions) == 0 {
		return nil
	}
	rs := make([]PartitionMeta, 0, len(d.Partitions))
	for _, p := range d.Partitions {
		rs = append(rs, p)
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].Range.Lo < rs[j].Range.Lo })

	if rs[0].Range.Lo != 0 {
		return fmt.Errorf("%w: nothing holds vertex ids below %d", ErrRangeGap, rs[0].Range.Lo)
	}
	for i := 1; i < len(rs); i++ {
		prev, cur := rs[i-1], rs[i]
		switch {
		case cur.Range.Lo < prev.Range.Hi:
			return fmt.Errorf("%w: partition %d [%d,%d) and partition %d [%d,%d)",
				ErrRangeOverlap, prev.ID, prev.Range.Lo, prev.Range.Hi,
				cur.ID, cur.Range.Lo, cur.Range.Hi)
		case cur.Range.Lo > prev.Range.Hi:
			return fmt.Errorf("%w: nothing holds [%d,%d)",
				ErrRangeGap, prev.Range.Hi, cur.Range.Lo)
		}
	}
	if last := rs[len(rs)-1]; last.Range.Hi != ^uint64(0) {
		return fmt.Errorf("%w: nothing holds vertex ids at or above %d", ErrRangeGap, last.Range.Hi)
	}
	return nil
}

// splitParentOf finds the partition whose range a newly reported one was
// carved out of.
//
// A split narrows the parent's high bound to the child's low bound and
// leaves the high bound alone, so that shape is the signature.
// mergeDonorOf finds the partition whose range, joined to cur's, is exactly
// reported -- the neighbour cur absorbed. Both sides are tried, because a
// merge can take the right-hand neighbour or the left-hand one.
func (d *Directory) mergeDonorOf(cur PartitionMeta, reported kv.VIDRange) (uint32, bool) {
	for _, pid := range sortedPartitions(d) {
		q := d.Partitions[pid]
		if q.ID == cur.ID || q.Range.Empty() || !q.Range.Adjacent(cur.Range) {
			continue
		}
		union := kv.VIDRange{
			Lo: min(cur.Range.Lo, q.Range.Lo),
			Hi: max(cur.Range.Hi, q.Range.Hi),
		}
		if union == reported {
			return q.ID, true
		}
	}
	return 0, false
}

func (d *Directory) splitParentOf(r kv.VIDRange) (uint32, uint64, bool) {
	for _, pid := range sortedPartitions(d) {
		p := d.Partitions[pid]
		if p.Range.Lo < r.Lo && p.Range.Hi == r.Hi {
			return pid, r.Lo, true
		}
	}
	return 0, 0, false
}

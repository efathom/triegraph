package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

// ErrOutOfRange means a write was routed to a partition that no longer owns
// the vertex — the caller acted on a directory this partition has moved past.
// It is RETRYABLE: refresh the directory and route again.
var ErrOutOfRange = errors.New("cluster: vertex is outside this partition's range")

// NextVertexID allocates a vertex id for a partition this node leads.
//
// It reads the partition's own range record rather than taking a range from
// the caller: the caller would have to get it from PD, and a stale range
// there produces a vid in the wrong partition — the exact failure this
// exists to prevent. The range record is written by split and is the
// partition's own account of what it owns.
func (n *Node) NextVertexID(ctx context.Context, pid uint32) (uint64, error) {
	r, err := n.Range(pid)
	if err != nil {
		return 0, err
	}
	var vid uint64
	err = n.Write(ctx, pid, func(x *kv.Txn) error {
		v, e := x.NextVertexIDIn(pid, r)
		vid = v
		return e
	})
	return vid, err
}

// Range reports the vertex-id range a partition owns.
//
// An absent record means the whole keyspace. That is the state every cluster
// starts in, and defaulting to "all" rather than "none" is what lets a
// pre-split store keep working with no migration.
func (n *Node) Range(pid uint32) (kv.VIDRange, error) {
	var r kv.VIDRange
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.PartitionRangeKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			r = kv.FullRange()
			return nil
		}
		if err != nil {
			return err
		}
		if len(v) != 16 {
			return fmt.Errorf("cluster: partition %d range record is %d bytes, want 16", pid, len(v))
		}
		r = kv.VIDRange{
			Lo: binary.BigEndian.Uint64(v[0:8]),
			Hi: binary.BigEndian.Uint64(v[8:16]),
		}
		return nil
	})
	return r, err
}

// rangeOp is the op that records a partition's range, so a caller can put it
// in the SAME batch as the data whose ownership it describes.
func rangeOp(pid uint32, r kv.VIDRange) kv.Op {
	var b [16]byte
	binary.BigEndian.PutUint64(b[0:8], r.Lo)
	binary.BigEndian.PutUint64(b[8:16], r.Hi)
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
			return fmt.Errorf("%w: vertex %d, partition %d holds [%d,%d)",
				ErrOutOfRange, vid, pid, r.Lo, r.Hi)
		}
	}
	return nil
}

// SetRange replicates a partition's ownership range.
//
// Production narrows a range only as part of a split, so this is the only
// way to give a cluster that starts with several partitions the ranges it
// should have had. It is deliberately not part of Open: a node's config says
// which partitions it hosts, not which slice of the keyspace each holds —
// that is PD's to decide, and PD is not necessarily running yet.
func (n *Node) SetRange(ctx context.Context, pid uint32, r kv.VIDRange) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	b, err := encodeBatch(pid, []kv.Op{rangeOp(pid, r)})
	if err != nil {
		return err
	}
	return g.ProposeWait(ctx, b)
}

package sampling

import (
	"context"
	"errors"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

// Router places vertices and names the node to ask for a partition.
// Satisfied by the PD-directory adapter in pdrouter.go.
type Router interface {
	// Route returns the partition holding vid.
	Route(ctx context.Context, vid uint64) (uint32, error)
	// Serve returns the node id to ask for pid: a learner if one exists,
	// else the leader, else the lowest voter. A partition the directory
	// does not list is an error wrapping ErrUnknownPartition; any other
	// error is the directory failing, to retry.
	Serve(ctx context.Context, pid uint32) (uint64, error)
	// Invalidate drops any cached directory, after a stale route.
	Invalidate()
	// Partitions lists every partition in the cluster with its vid range,
	// ascending by id: what a subscription with no partition_ids covers,
	// wherever they live. The ranges let the merged delta stream name the
	// vids a merged-away partition held when it must tell a trainer to
	// re-read them.
	Partitions(ctx context.Context) ([]PartitionInfo, error)
}

// ErrUnknownPartition is Serve's answer for a partition the directory does
// not list -- an answer, unlike the directory being unreachable.
var ErrUnknownPartition = errors.New("sampling: partition is not in the directory")

// PartitionInfo is one partition as the directory lists it.
type PartitionInfo struct {
	ID    uint32
	Range kv.VIDRange
}

// bucket is one partition's share of a frontier, each vertex with the
// seed it descends from.
type bucket struct {
	frontier []uint64
	seedOf   []uint64
}

// bucketFrontier groups a frontier by partition. A vertex no partition's
// range holds is dropped and counted: the directory is the only authority
// on placement, and guessing a partition would sample a vertex that is
// not there and report nothing wrong. Any other routing failure (the
// directory could not be fetched at all) fails the hop: dropping the whole
// frontier would be an empty block with OK on it.
func bucketFrontier(ctx context.Context, r Router, frontier, seedOf []uint64) (map[uint32]*bucket, int, error) {
	out := map[uint32]*bucket{}
	unrouted := 0
	for i, v := range frontier {
		pid, err := r.Route(ctx, v)
		if errors.Is(err, pd.ErrNoRoute) {
			unrouted++
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		b := out[pid]
		if b == nil {
			b = &bucket{}
			out[pid] = b
		}
		b.frontier = append(b.frontier, v)
		b.seedOf = append(b.seedOf, seedOf[i])
	}
	return out, unrouted, nil
}

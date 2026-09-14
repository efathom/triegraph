package sampling

import "context"

// Router places vertices and names the node to ask for a partition.
// Satisfied by the PD-directory adapter in pdrouter.go.
type Router interface {
	// Route returns the partition holding vid.
	Route(ctx context.Context, vid uint64) (uint32, error)
	// Serve returns the node id to ask for pid: a learner if one exists,
	// else the leader, else the lowest voter.
	Serve(ctx context.Context, pid uint32) (uint64, error)
	// Invalidate drops any cached directory, after a stale route.
	Invalidate()
}

// bucket is one partition's share of a frontier, each vertex with the
// seed it descends from.
type bucket struct {
	frontier []uint64
	seedOf   []uint64
}

// bucketFrontier groups a frontier by partition. A vertex no partition
// routes to is dropped and counted: the directory is the only authority
// on placement, and guessing a partition would sample a vertex that is
// not there and report nothing wrong.
func bucketFrontier(ctx context.Context, r Router, frontier, seedOf []uint64) (map[uint32]*bucket, int) {
	out := map[uint32]*bucket{}
	unrouted := 0
	for i, v := range frontier {
		pid, err := r.Route(ctx, v)
		if err != nil {
			unrouted++
			continue
		}
		b := out[pid]
		if b == nil {
			b = &bucket{}
			out[pid] = b
		}
		b.frontier = append(b.frontier, v)
		b.seedOf = append(b.seedOf, seedOf[i])
	}
	return out, unrouted
}

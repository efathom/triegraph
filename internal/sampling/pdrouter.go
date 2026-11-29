package sampling

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"triegraph/internal/pd"
)

// directorySource is the slice of *pd.Client the router reads. An interface
// so a unit test can hand it a Directory literal.
type directorySource interface {
	Directory(ctx context.Context) (*pd.Directory, error)
	InvalidateDirectory()
}

// pdRouter routes through the PD directory: learner first, because
// analytics reads belong off the voters (spec §7.5), then the leader, then
// the lowest voter, deterministically.
type pdRouter struct {
	pc   directorySource
	self uint64
}

// NewPDRouter routes through pc's directory. self is this node's id; a
// partition that routes to self is served locally by the caller, not
// through here.
func NewPDRouter(pc *pd.Client, self uint64) Router { return &pdRouter{pc: pc, self: self} }

func (r *pdRouter) Route(ctx context.Context, vid uint64) (uint32, error) {
	d, err := r.pc.Directory(ctx)
	if err != nil {
		return 0, err
	}
	p, err := d.Route(vid)
	if err != nil {
		return 0, err
	}
	return p.ID, nil
}

func (r *pdRouter) Serve(ctx context.Context, pid uint32) (uint64, error) {
	d, err := r.pc.Directory(ctx)
	if err != nil {
		return 0, err
	}
	p, ok := d.Partitions[pid]
	if !ok {
		return 0, fmt.Errorf("sampling: partition %d is not in the directory", pid)
	}
	return serveFrom(p), nil
}

// serveFrom picks the replica to ask: the lowest learner, else the leader
// if it is still a voter, else the lowest voter; 0 with no replicas.
func serveFrom(p pd.PartitionMeta) uint64 {
	if len(p.Learners) > 0 {
		return slices.Min(p.Learners)
	}
	if p.Leader != 0 && p.HasVoter(p.Leader) {
		return p.Leader
	}
	if len(p.Voters) == 0 {
		return 0
	}
	return slices.Min(p.Voters)
}

func (r *pdRouter) Invalidate() { r.pc.InvalidateDirectory() }

func (r *pdRouter) Partitions(ctx context.Context) ([]PartitionInfo, error) {
	d, err := r.pc.Directory(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]PartitionInfo, 0, len(d.Partitions))
	for pid, p := range d.Partitions {
		out = append(out, PartitionInfo{ID: pid, Range: p.Range})
	}
	slices.SortFunc(out, func(a, b PartitionInfo) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

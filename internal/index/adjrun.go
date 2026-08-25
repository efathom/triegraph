package index

import (
	"errors"
	"sort"

	"triegraph/internal/arena"
)

// AdjRun is an immutable sorted run of (dst, seq) pairs for one (src, etype)
// adjacency list, laid out in an arena as:
//
//	[n:uint32][pad:uint32][dsts:n*8][seqs:n*8]
//
// It is the Tier-0/Tier-1 physical format: LTJ cursors binary-search it;
// samplers draw uniform offsets from it.
type AdjRun struct {
	a   *arena.Arena
	off uint32
	n   int
}

// BuildAdjRun sorts (dsts, seqs) by (dst, seq) and writes the run into a.
func BuildAdjRun(a *arena.Arena, dsts, seqs []uint64) (AdjRun, error) {
	if len(dsts) != len(seqs) {
		return AdjRun{}, errMismatch
	}
	n := len(dsts)
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(i, j int) bool {
		if dsts[idx[i]] != dsts[idx[j]] {
			return dsts[idx[i]] < dsts[idx[j]]
		}
		return seqs[idx[i]] < seqs[idx[j]]
	})
	off, err := a.Alloc(8 + n*16)
	if err != nil {
		return AdjRun{}, err
	}
	a.PutUint32(off, uint32(n))
	a.PutUint32(off+4, 0)
	dv := a.Uint64s(off+8, n)
	sv := a.Uint64s(off+8+uint32(n*8), n)
	for i, j := range idx {
		dv[i] = dsts[j]
		sv[i] = seqs[j]
	}
	return AdjRun{a: a, off: off, n: n}, nil
}

var errMismatch = errors.New("index: dsts/seqs length mismatch")

// Cursor returns an LTJ cursor over the run's DISTINCT dst values. A run
// holds one entry per edge, so parallel edges repeat a dst; SliceCursor
// collapses those runs to satisfy the Cursor contract.
// Caller must hold a Pin on the arena for the cursor's lifetime.
func (r AdjRun) Cursor() Cursor {
	return NewSliceCursor(r.Dsts())
}

// Dsts returns the sorted dst array view (zero-copy).
func (r AdjRun) Dsts() []uint64 {
	return r.a.Uint64s(r.off+8, r.n)
}

// Seqs returns the seq array view (aligned with Dsts).
func (r AdjRun) Seqs() []uint64 {
	return r.a.Uint64s(r.off+8+uint32(r.n*8), r.n)
}

func (r AdjRun) Len() int { return r.n }

// DrawUniform returns k uniform draws from the run's dst values, with
// replacement. Note that the draw is over EDGES, not distinct neighbours:
// a dst reached by m parallel edges is m times as likely, which is the
// correct weighting for edge-uniform GraphSAGE fan-out.
// Used for uniform GraphSAGE fan-out: O(k) after the run is built.
func (r AdjRun) DrawUniform(k int, rng interface{ Intn(int) int }) []uint64 {
	out := make([]uint64, 0, k)
	d := r.Dsts()
	for i := 0; i < k && r.n > 0; i++ {
		out = append(out, d[rng.Intn(r.n)])
	}
	return out
}

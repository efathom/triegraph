package sampling

import (
	"context"
	"math/rand/v2"

	"triegraph/internal/rpc"
)

// LocalSampler is what one partition's Ring snapshot offers a hop. It is
// exactly the surface of *server.RingSampler that a hop needs, named here
// so this package does not import server (server registers this service,
// so the dependency runs the other way).
type LocalSampler interface {
	OutDegree(v uint64) int
	OutNeighbors(v uint64, yield func(w uint64) bool)
	SampleOut(v uint64, rng *rand.Rand) (uint64, bool)
	SampleWalk(v uint64, alpha float64, rng *rand.Rand) (uint64, bool)
	Close()
}

// Local opens samplers over the partitions this node holds.
type Local interface {
	// Hosted lists the partitions this node holds, ascending.
	Hosted() []uint32
	Hosts(pid uint32) bool
	// Open returns a sampler over pid's current snapshot restricted to
	// etypes (nil: every type), and the snapshot's timestamp -- 0 on an
	// unmanaged store.
	Open(ctx context.Context, pid uint32, etypes []uint16) (LocalSampler, uint64, error)
}

// HopParams is one hop's sampling parameters.
type HopParams struct {
	K               int
	Policy          rpc.Policy
	WithReplacement bool
	Hop             uint8
	RNGSeed         uint64 // 0 = random
}

// PPRAlpha is the walk restart probability PPR_BIASED steps with. It MUST
// equal server.WalkTableAlpha: a walk table answers only for the alpha it
// was sampled at, and any other value makes every draw a miss that
// silently degrades to uniform. server asserts the two agree in its tests,
// since this package cannot import it.
const PPRAlpha = 0.2

// hopRNG seeds the generator per (request seed, hop, partition), so the
// same request replays to the same draws whichever node coordinates it.
func hopRNG(seed uint64, hop uint8, pid uint32) *rand.Rand {
	if seed == 0 {
		return rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	return rand.New(rand.NewPCG(seed, uint64(hop)<<32|uint64(pid)))
}

// sampleHop draws p.K neighbours of every frontier vertex from s. A vertex
// with no out-edges contributes nothing; the caller still lists it in the
// block's frontier so the trainer knows it was asked.
//
// UNIFORM with replacement is K draws from the run (a repeated neighbour
// is a repeated edge, as GraphSAGE expects). Without replacement it is a
// partial Fisher-Yates over the run's positions: min(K, degree) distinct
// neighbours, in O(K) draws once the run is materialised. PPR_BIASED steps
// through SampleWalk when the sampler has a walk table for the vertex and
// falls back to uniform otherwise. EDGE_WEIGHT is uniform today: the Ring
// carries no per-edge weights and the sampler has no alias tables, so the
// spec's "else uniform" branch is the only one that exists.
func sampleHop(s LocalSampler, pid uint32, frontier, seedOf []uint64, p HopParams) []Edge {
	rng := hopRNG(p.RNGSeed, p.Hop, pid)
	out := make([]Edge, 0, len(frontier)*p.K)
	for i, v := range frontier {
		deg := s.OutDegree(v)
		if deg == 0 {
			continue
		}
		emit := func(dst uint64) {
			out = append(out, Edge{Seed: seedOf[i], Src: v, Dst: dst, Hop: p.Hop})
		}
		switch {
		case p.Policy == rpc.Policy_PPR_BIASED:
			for j := 0; j < p.K; j++ {
				if dst, ok := s.SampleWalk(v, PPRAlpha, rng); ok {
					emit(dst)
				} else if dst, ok := s.SampleOut(v, rng); ok {
					emit(dst)
				}
			}
		case p.WithReplacement:
			for j := 0; j < p.K; j++ {
				if dst, ok := s.SampleOut(v, rng); ok {
					emit(dst)
				}
			}
		case deg <= p.K:
			s.OutNeighbors(v, func(w uint64) bool { emit(w); return true })
		default:
			// Without replacement, degree > K: K distinct positions.
			run := make([]uint64, 0, deg)
			s.OutNeighbors(v, func(w uint64) bool { run = append(run, w); return true })
			for j := 0; j < p.K && j < len(run); j++ {
				r := j + rng.IntN(len(run)-j)
				run[j], run[r] = run[r], run[j]
				emit(run[j])
			}
		}
	}
	return out
}

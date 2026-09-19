package sampling

import (
	"context"
	"math/rand/v2"
	"sync"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// LocalSampler is what one partition's Ring snapshot offers a hop. It is
// exactly the surface of *server.RingSampler that a hop needs, named here
// so this package does not import server (server registers this service,
// so the dependency runs the other way).
type LocalSampler interface {
	// Run hands v's out-edges to fn for the duration of the call: n edges,
	// at(i) the i'th as (neighbour, edge type), grouped by type. Not called
	// for a vertex with no out-edges. fn must not call back into the
	// sampler.
	Run(v uint64, fn func(n int, at func(i int) (dst uint64, etype uint16)))
	// SampleWalk is one alpha-terminated walk from v, when the sampler has
	// a walk table for it.
	SampleWalk(v uint64, alpha float64, rng *rand.Rand) (uint64, bool)
	Close()
}

// Local opens samplers over the partitions this node holds.
type Local interface {
	// Hosted lists the partitions this node holds, ascending.
	Hosted() []uint32
	Hosts(pid uint32) bool
	// Range is pid's current vertex-id range. A partition that has split
	// still answers for its old range from an old Ring; this is what
	// stops it. ok is false when the partition has no range record (a
	// single-partition store owns everything).
	Range(pid uint32) (r kv.VIDRange, ok bool)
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
// is a repeated edge, as GraphSAGE expects). Without replacement it is
// min(K, degree) distinct positions: the whole run when K covers it, else
// a partial Fisher-Yates over a copy of the positions, O(degree) to set
// up, which is what a hub costs anyway to be looked at. PPR_BIASED steps
// through SampleWalk when the sampler has a walk table for the vertex and
// falls back to uniform otherwise. EDGE_WEIGHT is uniform today: the Ring
// carries no per-edge weights and the sampler has no alias tables, so the
// spec's "else uniform" branch is the only one that exists.
func sampleHop(s LocalSampler, pid uint32, frontier, seedOf []uint64, p HopParams) []Edge {
	rng := hopRNG(p.RNGSeed, p.Hop, pid)
	out := edgeBuf(len(frontier) * p.K)
	var scratch []int
	// One emit and one draw closure for the whole hop, not one pair per
	// frontier vertex: both escape through the LocalSampler interface, so
	// per-vertex closures were two heap objects per vertex -- ~53k for
	// the 26.6k frontier vertices of a 1024 x [25, 10] mini-batch on
	// ogbn-products, a tenth of the in-process profile in newobject
	// from here, plus the GC that followed it.
	var v, seed uint64
	emit := func(dst uint64, et uint16) {
		out = append(out, Edge{Seed: seed, Src: v, Dst: dst, EType: et, Hop: p.Hop})
	}
	draw := func(n int, at func(int) (uint64, uint16)) {
		switch {
		case p.Policy == rpc.Policy_PPR_BIASED:
			// A walk endpoint is not an edge of one type; it carries
			// no type, like a walk table carries none.
			for j := 0; j < p.K; j++ {
				if dst, ok := s.SampleWalk(v, PPRAlpha, rng); ok {
					emit(dst, 0)
				} else {
					emit(at(rng.IntN(n)))
				}
			}
		case p.WithReplacement:
			for j := 0; j < p.K; j++ {
				emit(at(rng.IntN(n)))
			}
		case n <= p.K:
			for j := 0; j < n; j++ {
				emit(at(j))
			}
		default:
			// Without replacement, degree > K: K distinct positions.
			scratch = scratch[:0]
			for j := 0; j < n; j++ {
				scratch = append(scratch, j)
			}
			for j := 0; j < p.K; j++ {
				r := j + rng.IntN(n-j)
				scratch[j], scratch[r] = scratch[r], scratch[j]
				emit(at(scratch[j]))
			}
		}
	}
	for i := range frontier {
		v, seed = frontier[i], seedOf[i]
		s.Run(v, draw)
	}
	return out
}

// edgeBufs recycles hop output. A hop's edges are megabytes that live for
// one block; allocating them fresh each time paid a page fault and a zero
// fill per mini-batch, which showed as madvise and memclr at the top of
// the profile. Callers hand the slice back through releaseEdges once the
// block is encoded and the next frontier taken from it.
var edgeBufs sync.Pool

func edgeBuf(n int) []Edge {
	if b, ok := edgeBufs.Get().(*[]Edge); ok && cap(*b) >= n {
		return (*b)[:0]
	}
	return make([]Edge, 0, n)
}

// releaseEdges returns a hop's edges to the pool.
func releaseEdges(edges []Edge) {
	if cap(edges) == 0 {
		return
	}
	edges = edges[:0]
	edgeBufs.Put(&edges)
}

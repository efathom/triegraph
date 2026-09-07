// Package analytics implements the built-in graph algorithms (spec §9).
// FORA below is the local (partition-scope) reference implementation;
// the distributed Delta-Push variant reuses the same push/walk kernels.
package analytics

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"sort"
	"time"
)

// GraphView is the read-only graph access required by analytics
// (the local half of spec §9.1 FragmentView).
type GraphView interface {
	OutDegree(v uint64) int
	// OutNeighbors calls yield for each out-neighbor of v until yield
	// returns false.
	OutNeighbors(v uint64, yield func(w uint64) bool)
	// InNeighbors calls yield for each in-neighbor of v until yield returns
	// false.
	//
	// Undirected traversal needs this. WCC treats edges as undirected, and an
	// implementation with only out-edges silently computes forward
	// reachability instead — a different answer that still looks like a
	// plausible component labelling.
	InNeighbors(v uint64, yield func(w uint64) bool)
}

// MapGraph is a test/dev GraphView over an adjacency map. It builds a reverse
// index at construction because InNeighbors would otherwise have to scan every
// adjacency list on every call, which turns a WCC superstep quadratic.
type MapGraph struct {
	out map[uint64][]uint64
	in  map[uint64][]uint64
}

func NewMapGraph(out map[uint64][]uint64) MapGraph {
	in := map[uint64][]uint64{}
	for v, ws := range out {
		for _, w := range ws {
			in[w] = append(in[w], v)
		}
	}
	return MapGraph{out: out, in: in}
}

func (g MapGraph) OutDegree(v uint64) int { return len(g.out[v]) }

func (g MapGraph) OutNeighbors(v uint64, yield func(w uint64) bool) {
	for _, w := range g.out[v] {
		if !yield(w) {
			return
		}
	}
}

func (g MapGraph) InNeighbors(v uint64, yield func(w uint64) bool) {
	for _, w := range g.in[v] {
		if !yield(w) {
			return
		}
	}
}

// Edges reports the out-edge count, which is what Equation 10's r_max
// needs. It counts every adjacency entry, including parallel edges.
func (g MapGraph) Edges() uint64 {
	var n uint64
	for _, ws := range g.out {
		n += uint64(len(ws))
	}
	return n
}

// SSPPRConfig carries the FORA accuracy knobs (spec §9.3).
type SSPPRConfig struct {
	Alpha   float64 // teleport/stop probability (default 0.2)
	Epsilon float64 // relative error (default 0.5)
	Delta   float64 // significance threshold (default 1/n)
	Pf      float64 // failure probability (default 1/n)
	RMax    float64 // forward-push threshold override; 0 = auto

	// Tuner supplies r_max from the measured cost ratio. Nil means use
	// RMaxClosed (Equation 10 at c = 1). RMax overrides both.
	Tuner *Tuner
}

func (c *SSPPRConfig) defaults(n uint64) {
	if c.Alpha == 0 {
		c.Alpha = 0.2
	}
	if c.Epsilon == 0 {
		c.Epsilon = 0.5
	}
	if c.Delta == 0 {
		c.Delta = 1 / float64(n)
	}
	if c.Pf == 0 {
		c.Pf = 1 / float64(n)
	}
}

// Score is one (vertex, ppr) estimate.
type Score struct {
	VID uint64
	PPR float64
}

// Result is one FORA run's cost, reported alongside the estimate. These are
// not diagnostics: Tuner.Observe learns the push/walk cost ratio from them,
// and internal/obs needs them for NFR-6 to be measurable at all.
type Result struct {
	PushEdges uint64 // out-edges traversed by the push phase
	WalkSteps uint64 // random-walk hops taken
	Walks     uint64 // walks started
	RMax      float64
	// RMaxSource names where RMax came from: "config", "closed" (Eq. 10 on
	// a known m), or a Tuner source (Task 8). A run whose threshold came
	// from a guess must say so.
	RMaxSource   string
	PushDuration time.Duration
	WalkDuration time.Duration
	// TabledWalks is how many of Walks were answered from a pre-sampled walk
	// table instead of being walked live.
	//
	// It is not a diagnostic: Tuner.Observe refuses to learn from a run with
	// any of them, because WalkDuration/WalkSteps then measures a cache
	// lookup rather than a walk step, and the ratio it would learn would move
	// work onto the push phase on the strength of a number about something
	// else entirely.
	TabledWalks uint64
}

// FORA computes approximate single-source personalized PageRank
// (Wang et al., arXiv:1908.10583).
//
// n is the vertex count (it sets the default Delta and Pf); m is the EDGE
// count, which Equation 10's r_max needs. They are separate parameters
// because they are separate graph properties -- an earlier version used n
// for both and was wrong by sqrt(alpha*m/n).
//
// Guarantee: with probability >= 1-Pf,
//
//	|est(s,t) - pi(s,t)| <= Epsilon * pi(s,t)   for every t with pi(s,t) >= Delta.
//
// Dangling vertices teleport to the source in both phases: their (1-alpha)
// mass returns to s, and a walk reaching one restarts at s. This is the
// textbook personalized-PageRank convention (dangling rows of P replaced by
// e_s). Global PageRank in internal/pie/algo uses uniform redistribution
// instead; that divergence is intended, because Graphalytics fixes the
// convention there and "personalized" fixes it here.
//
// FAILURE CONTRACT. FORA returns (nil, res) when the sampler reports an
// error: a storage failure cannot be folded into an estimate, and returning
// a partial map would look exactly like a clean answer over a sparser
// graph. res is still filled in with the work done up to the failure, so a
// caller can log it. A nil map is the only in-band signal, so callers MUST
// check smp.Err() to learn what went wrong -- and should check it even on a
// non-nil map if they hold the sampler afterwards, since the error field is
// sticky.
func FORA(smp NeighborSampler, src, n, m uint64, cfg SSPPRConfig, rng *rand.Rand) (map[uint64]float64, Result) {
	cfg.defaults(n)

	var res Result

	// ---------- Phase 1: forward push ----------
	pushStart := time.Now()

	reserve := make(map[uint64]float64)
	residue := map[uint64]float64{src: 1}

	rmax, rmaxSource := cfg.RMax, "config"
	if rmax == 0 {
		if cfg.Tuner != nil {
			rmax, rmaxSource = cfg.Tuner.RMax(m, smp.OutDegree(src), cfg)
		} else {
			rmax, rmaxSource = RMaxClosed(m, cfg), "closed"
		}
	}
	res.RMax, res.RMaxSource = rmax, rmaxSource

	deg := func(v uint64) int {
		if d := smp.OutDegree(v); d > 0 {
			return d
		}
		return 1 // dangling: one edge, to s
	}

	h := &residueHeap{}
	heap.Init(h)
	pushIfActive := func(v uint64) {
		if p := residue[v] / float64(deg(v)); p > rmax {
			heap.Push(h, pushItem{v: v, prio: p})
		}
	}
	pushIfActive(src)

	// residueMass is the total undistributed residue. Pushing v moves
	// alpha*r of it into the reserve and redistributes the rest, so the
	// total falls by exactly alpha*r.
	residueMass := 1.0
	pops := uint64(0)
	walkBudget := WalkBudget(cfg)
	costRatio := 1.0
	if cfg.Tuner != nil {
		costRatio = cfg.Tuner.CostRatio()
	}

	for h.Len() > 0 {
		it := heap.Pop(h).(pushItem)
		r := residue[it.v]
		d := deg(it.v)
		// Max-heap pops the freshest (largest) entry for a node first;
		// after processing, residue is 0 and stale entries fail this check.
		if r <= 0 || r/float64(d) <= rmax {
			continue
		}

		// Online cost guard. Every guardInterval pops, compare the push
		// work already done against the walk work still projected. Once
		// pushing has stopped paying, stop -- the epsilon/p_f guarantee is
		// independent of where the push stops, because omega_i is computed
		// from whatever residue actually remains, so this trades cost and
		// nothing else. This is what adapts to THIS source's
		// neighbourhood, which neither n nor m knows anything about.
		//
		// The /cfg.Alpha converts walk COUNT to walk STEPS, and that
		// conversion is why it belongs here (this is not double-counting
		// alpha against WalkBudget, which already has none in it):
		//
		//	residueMass * walkBudget  =  Omega, the walks still to run
		//	                             (sum of ceil(r_i * W) over the
		//	                             remaining residue)
		//	each walk runs 1/alpha steps in expectation (geometric, stop
		//	probability alpha), so
		//	remaining walk STEPS  =  Omega / alpha
		//	                      =  residueMass * walkBudget / alpha
		//	c = cost(walk step) / cost(push edge), so
		//	remaining walk work in push-edge units
		//	                      =  c * residueMass * walkBudget / alpha
		//
		// res.PushEdges also counts edges, so both sides of the comparison
		// below are in push-edge units.
		pops++
		if cfg.Tuner != nil && pops%guardInterval == 0 {
			projected := costRatio * residueMass * walkBudget / cfg.Alpha
			if float64(res.PushEdges) > projected {
				break
			}
		}

		residueMass -= cfg.Alpha * r
		reserve[it.v] += cfg.Alpha * r
		mass := (1 - cfg.Alpha) * r / float64(d)
		residue[it.v] = 0
		d0 := smp.OutDegree(it.v)
		if d0 == 0 {
			// Teleport to source (spec Decision 1): a dangling vertex's
			// damped mass returns to s, matching the textbook personalized
			// PageRank surfer whose transition matrix has dangling rows
			// replaced by e_s. The self-loop convention this replaces left
			// the mass at v, inflating every sink's score -- the same
			// reason M3-3's PageRank abandoned it for Graphalytics parity.
			//
			// Termination is not at risk: mass returning to s is already
			// damped by (1-alpha) and decays geometrically.
			residue[src] += mass
			pushIfActive(src)
			// This branch pushes one edge too -- the virtual edge to s that
			// deg()'s dangling convention invents -- so it must be counted.
			// Leaving it out understates push work on a sink-heavy graph,
			// which both inflates Tuner.Observe's measured per-push cost
			// (the same duration divided by fewer edges) and shrinks the
			// online guard's left-hand side, so the guard stops the push
			// later than the cost model says it should.
			res.PushEdges++
			continue
		}
		smp.OutNeighbors(it.v, func(w uint64) bool {
			residue[w] += mass
			pushIfActive(w)
			res.PushEdges++
			return true
		})
	}

	res.PushDuration = time.Since(pushStart)

	// ---------- Phase 2: Monte Carlo random walks ----------
	walkStart := time.Now()
	// A sampler that can serve whole walks from a pre-sampled table serves
	// them; one that cannot, or that misses, is walked live below. The type
	// assertion is the only place this is decided, so a sampler with no table
	// runs exactly the code it ran before walk tables existed.
	ws, _ := smp.(WalkSampler)
	walksPerUnit := WalkBudget(cfg)

	est := make(map[uint64]float64, len(reserve)+len(residue))
	for t, rv := range reserve {
		est[t] = rv
	}

	// Phase 2 must visit residues in a fixed order. Go randomizes map
	// iteration, and this loop draws from rng, so ranging the map directly
	// makes the same seed produce different walks on every run. Sorting by
	// vertex id costs one O(|R| log |R|) sort and buys reproducibility,
	// which every equivalence and recall test in M3-4 depends on.
	//
	// Sorting the OUTER loop is sufficient. The inner `range counts` visits
	// distinct target ids, so each est[t] receives exactly one term per
	// outer iteration and its float accumulation order is fixed by this
	// order alone.
	order := make([]uint64, 0, len(residue))
	for v := range residue {
		order = append(order, v)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })

	for _, v := range order {
		r := residue[v]
		if r <= 0 {
			continue
		}
		omega := uint64(math.Ceil(r * walksPerUnit))
		if omega == 0 {
			continue
		}
		counts := make(map[uint64]uint64, 64)
		for i := uint64(0); i < omega; i++ {
			res.Walks++
			if ws != nil {
				// A hit answers the whole walk; a miss must have consumed
				// nothing from rng, so the live walk below is the same walk
				// it would have been with no table at all.
				if end, ok := ws.SampleWalk(v, cfg.Alpha, rng); ok {
					res.TabledWalks++
					counts[end]++
					continue
				}
			}
			cur := v
			// The alpha-termination test lives in the loop condition. A
			// `continue` below re-evaluates it, exactly as breaking out of a
			// leading `if` did, so the RNG consumption sequence is unchanged
			// -- which the bit-identical equivalence tests depend on.
			for rng.Float64() >= cfg.Alpha {
				res.WalkSteps++
				w, ok := smp.SampleOut(cur, rng)
				if !ok {
					// Either genuinely dangling, or the sampler failed. Err
					// distinguishes them, and it must be checked HERE: a
					// storage failure that fell through to the teleport would
					// land as extra mass at s and look like a clean answer.
					if smp.Err() != nil {
						return nil, res
					}
					cur = src // dangling: teleport to source
					continue
				}
				cur = w
			}
			counts[cur]++
		}
		for t, c := range counts {
			est[t] += r * float64(c) / float64(omega)
		}
	}

	res.WalkDuration = time.Since(walkStart)

	// A failure recorded mid-phase is sticky, so check once more even if
	// every draw returned ok.
	if smp.Err() != nil {
		return nil, res
	}
	return est, res
}

// TopScores returns the k highest-PPR vertices, ties broken by VID.
func TopScores(est map[uint64]float64, k int) []Score {
	out := make([]Score, 0, len(est))
	for v, s := range est {
		out = append(out, Score{VID: v, PPR: s})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PPR != out[j].PPR {
			return out[i].PPR > out[j].PPR
		}
		return out[i].VID < out[j].VID
	})
	if k < len(out) {
		out = out[:k]
	}
	return out
}

// pushItem is a residue-heap entry (max-heap by residue/degree).
type pushItem struct {
	v    uint64
	prio float64
}

type residueHeap []pushItem

func (h residueHeap) Len() int           { return len(h) }
func (h residueHeap) Less(i, j int) bool { return h[i].prio > h[j].prio }
func (h residueHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *residueHeap) Push(x any)        { *h = append(*h, x.(pushItem)) }
func (h *residueHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// Package analytics implements the built-in graph algorithms (spec §9).
// FORA below is the local (partition-scope) reference implementation;
// the distributed Delta-Push variant reuses the same push/walk kernels.
package analytics

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"sort"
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
func FORA(g GraphView, src, n, m uint64, cfg SSPPRConfig, rng *rand.Rand) map[uint64]float64 {
	cfg.defaults(n)

	// ---------- Phase 1: forward push ----------
	reserve := make(map[uint64]float64)
	residue := map[uint64]float64{src: 1}

	rmax := cfg.RMax
	if rmax == 0 {
		rmax = RMaxClosed(m, cfg)
	}

	deg := func(v uint64) int {
		if d := g.OutDegree(v); d > 0 {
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

	for h.Len() > 0 {
		it := heap.Pop(h).(pushItem)
		r := residue[it.v]
		d := deg(it.v)
		// Max-heap pops the freshest (largest) entry for a node first;
		// after processing, residue is 0 and stale entries fail this check.
		if r <= 0 || r/float64(d) <= rmax {
			continue
		}
		reserve[it.v] += cfg.Alpha * r
		mass := (1 - cfg.Alpha) * r / float64(d)
		residue[it.v] = 0
		d0 := g.OutDegree(it.v)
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
			continue
		}
		g.OutNeighbors(it.v, func(w uint64) bool {
			residue[w] += mass
			pushIfActive(w)
			return true
		})
	}

	// ---------- Phase 2: Monte Carlo random walks ----------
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
			cur := v
			for rng.Float64() >= cfg.Alpha {
				d := g.OutDegree(cur)
				if d == 0 {
					cur = src // dangling: teleport to source
					continue
				}
				// Uniform out-neighbor, kth pick. Production path draws via
				// AdjRun.DrawUniform / AliasTable in O(1) (spec §10.2).
				k := rng.IntN(d)
				j := 0
				g.OutNeighbors(cur, func(w uint64) bool {
					if j == k {
						cur = w
						return false
					}
					j++
					return true
				})
			}
			counts[cur]++
		}
		for t, c := range counts {
			est[t] += r * float64(c) / float64(omega)
		}
	}
	return est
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

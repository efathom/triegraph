package analytics

import (
	"math"
	"math/rand/v2"
	"sort"
)

// exactIterations bounds the power iteration. Convergence is geometric in
// (1-alpha), so at alpha = 0.2 each iteration cuts the residual by 0.8 and
// 200 iterations reach ~1e-19 -- far below any tolerance a recall gate
// cares about.
const exactIterations = 200

// ExactPPR computes single-source personalized PageRank by power iteration,
// under the SAME teleport-to-source convention FORA uses: dangling rows of
// P are replaced by e_s, so a dangling vertex keeps none of its own mass.
//
// Matching conventions is the whole point. An exact reference computed
// under the self-loop convention would disagree with the estimator by more
// than the guarantee's band on any graph with sinks, and the disagreement
// would look like an accuracy failure rather than a specification mismatch.
//
// It lives outside _test.go so cmd/bench scores against the same reference
// the unit tests do.
func ExactPPR(smp NeighborSampler, src uint64, alpha float64) map[uint64]float64 {
	pi := map[uint64]float64{src: 1}
	for iter := 0; iter < exactIterations; iter++ {
		next := map[uint64]float64{src: alpha}
		for v, mass := range pi {
			if mass == 0 {
				continue
			}
			d := smp.OutDegree(v)
			if d == 0 {
				next[src] += (1 - alpha) * mass // teleport to source
				continue
			}
			share := (1 - alpha) * mass / float64(d)
			smp.OutNeighbors(v, func(w uint64) bool {
				next[w] += share
				return true
			})
		}
		var delta float64
		for v, m := range next {
			delta += math.Abs(m - pi[v])
		}
		for v, m := range pi {
			if _, ok := next[v]; !ok {
				delta += m
			}
		}
		pi = next
		if delta < 1e-12 {
			break
		}
	}
	return pi
}

// RecallAtK is |top-k(est) ∩ top-k(exact)| / k, the M3 exit gate's measure.
// It returns 0 when either ranking has fewer than k entries: a gate cannot
// pass by having too few candidates to be wrong about.
func RecallAtK(est, exact map[uint64]float64, k int) float64 {
	if k <= 0 {
		return 0
	}
	a, b := TopScores(est, k), TopScores(exact, k)
	if len(a) < k || len(b) < k {
		return 0
	}
	want := make(map[uint64]bool, k)
	for _, s := range b {
		want[s.VID] = true
	}
	hits := 0
	for _, s := range a {
		if want[s.VID] {
			hits++
		}
	}
	return float64(hits) / float64(k)
}

// PowerLawGraph builds a preferential-attachment graph: vertex i attaches
// to edgesPerVertex earlier vertices chosen proportionally to their current
// in-degree, which yields the hub-heavy degree distribution real graphs
// have.
//
// The skew is the point. On a near-regular graph every vertex's PPR is
// about the same, so any ranking scores well and a recall gate tests
// nothing.
func PowerLawGraph(rng *rand.Rand, n, edgesPerVertex int) MapGraph {
	out := make(map[uint64][]uint64, n)
	// targets is a multiset: each appearance of a vertex is one in-edge, so
	// drawing uniformly from it is drawing proportionally to in-degree.
	targets := []uint64{0}
	for i := 1; i < n; i++ {
		v := uint64(i)
		seen := map[uint64]bool{}
		for j := 0; j < edgesPerVertex && j < i; j++ {
			w := targets[rng.IntN(len(targets))]
			if w == v || seen[w] {
				continue // no self-loops, no parallel edges
			}
			seen[w] = true
			out[v] = append(out[v], w)
			targets = append(targets, w)
		}
		targets = append(targets, v)
	}
	for v := range out {
		sort.Slice(out[v], func(i, j int) bool { return out[v][i] < out[v][j] })
	}
	return NewMapGraph(out)
}

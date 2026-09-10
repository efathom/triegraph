package algo

// This file holds the PageRank REFERENCE implementation.
//
// It lives outside _test.go for the same reason analytics.ExactPPR does:
// the M3 exit gate is scored by cmd/bench against a real graph, and a
// gate that scored against a different reference than the unit tests
// would be checking something else. One reference, two callers.

// powerIteration is the REFERENCE: a dense, deliberately slow power iteration
// written straight from the PageRank definition
//
//	r(v) = (1-d)/N + d * (sum over u -> v of r(u)/outdeg(u) + D/N)
//
// where D is the total mass on dangling vertices, redistributed uniformly
// (Graphalytics convention). It is written independently of pagerank.go —
// different data structures, different iteration scheme (synchronous Jacobi
// over a dense vertex list, not accumulative residue push) — so the two can
// only agree by both being right.
//
// It is intentionally not clever: no convergence test, no sparsity, no
// early exit. Errors shrink by a factor of d each iteration, so `iters` in the
// hundreds puts it at machine precision and there is nothing left to get wrong.
//
// If this and PageRank disagree, that is the test working. Fix pagerank.go.
// PowerIterationPageRank is exported for the gate harness; the unit
// tests call it through the same name.
func PowerIterationPageRank(out map[uint64][]uint64, verts []uint64, d float64, iters int) map[uint64]float64 {
	n := float64(len(verts))
	rank := make(map[uint64]float64, len(verts))
	for _, v := range verts {
		rank[v] = 1 / n // any distribution summing to 1 converges to the same fixpoint
	}
	for i := 0; i < iters; i++ {
		// Uniform dangling redistribution: the mass on vertices with no
		// out-edges is dealt over all N vertices (Graphalytics). This is
		// the convention pagerank.go's aggregate channel exists to serve.
		var dangling float64
		for _, v := range verts {
			if len(out[v]) == 0 {
				dangling += rank[v]
			}
		}
		leak := d * dangling / n
		next := make(map[uint64]float64, len(verts))
		for _, v := range verts {
			next[v] = (1-d)/n + leak
		}
		for _, v := range verts {
			deg := len(out[v])
			if deg == 0 {
				continue
			}
			share := d * rank[v] / float64(deg)
			for _, w := range out[v] {
				next[w] += share
			}
		}
		rank = next
	}
	return rank
}

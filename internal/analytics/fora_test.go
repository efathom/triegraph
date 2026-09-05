package analytics

import (
	"math"
	"math/rand/v2"
	"testing"
)

// exactPPR computes single-source PPR by power iteration under the same
// teleport-to-source convention FORA uses: dangling rows of P are replaced
// by e_s, so a dangling vertex keeps none of its own mass.
func exactPPR(g MapGraph, src uint64, n uint64, alpha float64) map[uint64]float64 {
	pi := map[uint64]float64{src: 1}
	for iter := 0; iter < 200; iter++ {
		next := map[uint64]float64{src: alpha}
		for v, mass := range pi {
			if mass == 0 {
				continue
			}
			d := g.OutDegree(v)
			if d == 0 {
				next[src] += (1 - alpha) * mass // teleport to source
				continue
			}
			share := (1 - alpha) * mass / float64(d)
			g.OutNeighbors(v, func(w uint64) bool {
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

func randomGraph(r *rand.Rand, n uint64, p float64) MapGraph {
	out := map[uint64][]uint64{}
	for i := uint64(0); i < n; i++ {
		for j := uint64(0); j < n; j++ {
			if i != j && r.Float64() < p {
				out[i] = append(out[i], j)
			}
		}
	}
	return NewMapGraph(out)
}

// FORA's estimate must land within the guaranteed relative-error band for
// significant vertices, on a fixed seed (spec §9.3, §13.3).
func TestFORAVsExact(t *testing.T) {
	r := rand.New(rand.NewPCG(42, 0))
	const n = uint64(60)
	g := randomGraph(r, n, 0.08)

	const alpha = 0.2
	exact := exactPPR(g, 7, n, alpha)

	est, _ := FORA(NewGraphSampler(g), 7, n, g.Edges(), SSPPRConfig{Alpha: alpha}, rand.New(rand.NewPCG(7, 7)))

	// Source always holds at least alpha mass (walk stops immediately w.p. alpha).
	if est[7] < alpha {
		t.Fatalf("est[src] = %f < alpha", est[7])
	}

	// Relative-error band for significant vertices, at the paper's own
	// guarantee: |est-exact| <= eps*exact for targets with pi >= delta, w.p.
	// >= 1-pf (eps = cfg.Epsilon = 0.5, the SSPPRConfig default). Previously
	// loosened to 0.75 to paper over the vertex-count factor that inflated
	// every run's walk budget by n; with that factor gone the corrected
	// walk count already lands inside the paper's own band on this seed.
	const eps = 0.5
	delta := 1.5 / float64(n)
	for v, exactV := range exact {
		if exactV < delta {
			continue
		}
		got := est[v]
		if got < exactV*(1-eps) || got > exactV*(1+eps) {
			t.Fatalf("vid %d: est %f outside [%g,%g]*exact %f", v, got, 1-eps, 1+eps, exactV)
		}
	}

	// Total mass should be close to 1.
	var sum float64
	for _, s := range est {
		sum += s
	}
	if math.Abs(sum-1) > 0.25 {
		t.Fatalf("total mass %f not near 1", sum)
	}
}

// InNeighbors is what makes undirected traversal possible. WCC needs it:
// weakly connected components treats edges as undirected, and with out-edges
// alone the computation silently becomes forward reachability — a different
// answer that still looks plausible.
func TestMapGraphInNeighbors(t *testing.T) {
	g := NewMapGraph(map[uint64][]uint64{1: {2, 3}, 2: {3}})
	got := map[uint64][]uint64{}
	for _, v := range []uint64{1, 2, 3} {
		g.InNeighbors(v, func(w uint64) bool {
			got[v] = append(got[v], w)
			return true
		})
	}
	if len(got[1]) != 0 {
		t.Errorf("vertex 1 has in-neighbours %v, want none", got[1])
	}
	if len(got[2]) != 1 || got[2][0] != 1 {
		t.Errorf("vertex 2 in-neighbours = %v, want [1]", got[2])
	}
	if len(got[3]) != 2 {
		t.Errorf("vertex 3 in-neighbours = %v, want 1 and 2", got[3])
	}
}

// Early stop must be honoured, matching OutNeighbors' contract.
func TestMapGraphInNeighborsStopsEarly(t *testing.T) {
	g := NewMapGraph(map[uint64][]uint64{1: {3}, 2: {3}})
	n := 0
	g.InNeighbors(3, func(uint64) bool { n++; return false })
	if n != 1 {
		t.Errorf("yield called %d times after returning false, want 1", n)
	}
}

// Sanity: FORA must terminate quickly and produce non-trivial rankings on a
// larger graph. Note the test-sized Delta/Pf: at n=20k the full-strength
// guarantee (delta=1/n) would need ~1e12 walks; production graphs are 1e5x
// larger, where the bound is meaningful and the forward push dominates.
func TestFORAScaleSmoke(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	const n = uint64(2_000)
	g := randomGraph(r, n, 0.002)
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 5.0 / float64(n), Pf: 0.1}
	est, _ := FORA(NewGraphSampler(g), 0, n, g.Edges(), cfg, rand.New(rand.NewPCG(2, 2)))
	top := TopScores(est, 10)
	if len(top) == 0 || top[0].PPR <= 0 {
		t.Fatalf("empty top-k: %+v", top)
	}
	for i := 1; i < len(top); i++ {
		if top[i-1].PPR < top[i].PPR {
			t.Fatalf("top-k not sorted")
		}
	}
}

// Two runs at the same seed must agree bit for bit. They did not: phase 2
// ranged over the residue map while drawing from rng, and Go randomizes map
// iteration order, so the same seed produced different walks. Every
// equivalence and recall test in M3-4 rests on this holding.
func TestFORAIsDeterministicAcrossRuns(t *testing.T) {
	g := randomGraph(rand.New(rand.NewPCG(11, 12)), 200, 0.05)
	const n = uint64(200)
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1.0 / 200, Pf: 0.1}

	first, _ := FORA(NewGraphSampler(g), 0, n, g.Edges(), cfg, rand.New(rand.NewPCG(5, 6)))
	for trial := 0; trial < 8; trial++ {
		got, _ := FORA(NewGraphSampler(g), 0, n, g.Edges(), cfg, rand.New(rand.NewPCG(5, 6)))
		if len(got) != len(first) {
			t.Fatalf("trial %d: %d scores, want %d", trial, len(got), len(first))
		}
		for v, want := range first {
			if got[v] != want {
				t.Fatalf("trial %d: vertex %d = %v, want exactly %v", trial, v, got[v], want)
			}
		}
	}
}

// Under teleport-to-source, a dangling vertex keeps no mass of its own: the
// surfer that reaches it restarts at s. Under the old self-loop convention
// the walk stayed put and terminated there, inflating the sink's score.
//
// Graph: 0 -> 1, 1 is dangling. With alpha, pi(0,0) = alpha + (1-alpha)*
// [mass that returns to 0]. The sharp, convention-distinguishing check is
// that vertex 1's score must equal the exact value, and that the estimate
// matches exact PPR computed under the SAME convention.
func TestFORATeleportsDanglingMassToSource(t *testing.T) {
	g := NewMapGraph(map[uint64][]uint64{0: {1}}) // 1 has no out-edges
	const n = uint64(2)
	const alpha = 0.2
	cfg := SSPPRConfig{Alpha: alpha, Epsilon: 0.3, Delta: 0.01, Pf: 0.05}

	exact := exactPPR(g, 0, n, alpha)
	est, _ := FORA(NewGraphSampler(g), 0, n, g.Edges(), cfg, rand.New(rand.NewPCG(21, 22)))

	// Mass is conserved: nothing is lost at the sink.
	var total float64
	for _, s := range est {
		total += s
	}
	if math.Abs(total-1) > 0.02 {
		t.Fatalf("total mass %g, want ~1", total)
	}
	for v, want := range exact {
		if want < cfg.Delta {
			continue
		}
		if got := est[v]; math.Abs(got-want) > cfg.Epsilon*want {
			t.Fatalf("vertex %d: est %g, exact %g, outside the %g relative band",
				v, got, want, cfg.Epsilon)
		}
	}

	// Under self-loop, the sink absorbs and pi(0,1) is markedly larger than
	// under teleport. Pin the teleport value so a silent revert is caught.
	// teleport: pi(0,1) = (1-alpha)*pi(0,0), pi(0,0) = alpha/(1-(1-alpha)^2)
	wantSrc := alpha / (1 - (1-alpha)*(1-alpha))
	if got := exact[0]; math.Abs(got-wantSrc) > 1e-9 {
		t.Fatalf("exactPPR still uses the self-loop convention: pi(0,0) = %g, want %g",
			got, wantSrc)
	}
}

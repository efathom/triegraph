package analytics

import (
	"math"
	"testing"
)

// The walk budget is Algorithm 2 lines 4+7 of arXiv:1908.10583 with r_sum
// cancelled: W = (2eps/3 + 2) * ln(2/pf) / (eps^2 * delta). There is NO
// vertex-count factor. fora.go carried one, which at the conventional
// delta = 1/n inflated every run's walk count by a factor of n.
func TestWalkBudgetHasNoVertexCountFactor(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	want := (2*0.5/3 + 2) * math.Log(2/1e-6) / (0.5 * 0.5 * 1e-6)
	got := WalkBudget(cfg)
	if math.Abs(got-want)/want > 1e-12 {
		t.Fatalf("WalkBudget = %g, want %g", got, want)
	}
}

// Equation 10, section 3.2: r_max = (eps/sqrt(m)) * sqrt(delta /
// ((2eps/3+2) * log(2/pf))), which is exactly 1/sqrt(m*W). m is the EDGE
// count and alpha does not appear -- the balanced terms are O(1/r_max) for
// push and O(m*r_max*W) for walks.
func TestRMaxIsPaperEquation10(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	const m = uint64(1e7)

	paper := (cfg.Epsilon / math.Sqrt(float64(m))) *
		math.Sqrt(cfg.Delta/((2*cfg.Epsilon/3+2)*math.Log(2/cfg.Pf)))
	got := RMaxClosed(m, cfg)
	if math.Abs(got-paper)/paper > 1e-12 {
		t.Fatalf("RMaxClosed = %g, want %g (Eq. 10)", got, paper)
	}
	if want := 1 / math.Sqrt(float64(m)*WalkBudget(cfg)); math.Abs(got-want)/want > 1e-12 {
		t.Fatalf("RMaxClosed = %g, want 1/sqrt(m*W) = %g", got, want)
	}
}

// The old formula used n where the paper uses m and multiplied by alpha.
// Pin the size of that error so a regression is loud: old/new =
// sqrt(alpha*m/n).
func TestRMaxDiffersFromTheOldFormulaByExactlySqrtAlphaMOverN(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	const n, m = uint64(1e6), uint64(1e7)

	old := cfg.Epsilon * math.Sqrt(cfg.Alpha*cfg.Delta/
		(float64(n)*(2*cfg.Epsilon/3+2)*math.Log(2/cfg.Pf)))
	ratio := old / RMaxClosed(m, cfg)
	want := math.Sqrt(cfg.Alpha * float64(m) / float64(n))
	if math.Abs(ratio-want)/want > 1e-12 {
		t.Fatalf("old/new = %g, want sqrt(alpha*m/n) = %g", ratio, want)
	}
}

// Guarding the degenerate inputs: an empty graph must not produce Inf or
// NaN thresholds that then make every vertex look active.
func TestRMaxRejectsZeroEdges(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	if got := RMaxClosed(0, cfg); got <= 0 || math.IsInf(got, 0) || math.IsNaN(got) {
		t.Fatalf("RMaxClosed(0) = %g, want a finite positive fallback", got)
	}
}

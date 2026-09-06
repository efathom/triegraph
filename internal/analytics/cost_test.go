package analytics

import (
	"math"
	"testing"
	"time"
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

// At c = 1 and no clamp, the tuner must reproduce Equation 10 exactly. The
// autotune's whole novel content is c; everything else is the paper.
func TestTunerAtUnitCostRatioIsEquation10(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	const m = uint64(1e7)
	got, src := NewTuner(1.0).RMax(m, 1000, cfg)
	want := RMaxClosed(m, cfg)
	if math.Abs(got-want)/want > 1e-12 {
		t.Fatalf("RMax = %g, want Eq.10 = %g (source %q)", got, want, src)
	}
}

// tau* scales as 1/sqrt(c*m*W): monotone decreasing in each.
func TestTunerRMaxIsMonotone(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	lo, _ := NewTuner(1.0).RMax(1e6, 1_000_000, cfg)
	hi, _ := NewTuner(1.0).RMax(1e8, 1_000_000, cfg)
	if !(hi < lo) {
		t.Fatalf("RMax did not decrease with m: %g -> %g", lo, hi)
	}
	cheap, _ := NewTuner(1.0).RMax(1e7, 1_000_000, cfg)
	dear, _ := NewTuner(100.0).RMax(1e7, 1_000_000, cfg)
	if !(dear < cheap) {
		t.Fatalf("RMax did not decrease with c: %g -> %g", cheap, dear)
	}
	loose := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-3, Pf: 1e-6} // small W
	big, _ := NewTuner(1.0).RMax(1e7, 1_000_000, loose)
	if !(big > cheap) {
		t.Fatalf("RMax did not increase as W fell: %g vs %g", big, cheap)
	}
}

// A tau above 1/deg(s) leaves the source itself inactive, so the push phase
// never runs and FORA degrades to plain Monte Carlo. The ceiling is
// per-source because deg(s) varies per query.
func TestTunerClampsBelowOneOverSourceDegree(t *testing.T) {
	// Tiny W and tiny m push tau* very high.
	//
	// DEVIATION from the task-8 brief: the brief's literal Delta/Pf of 0.5
	// give W ~= 8.90, tau* ~= 0.237, which never crosses the 1/deg(s) = 0.25
	// ceiling (source comes back "tuned", not "tuned:ceiling"). Delta/Pf of
	// 0.9 -- larger, so W is smaller, matching the "tiny W" comment's intent
	// -- give W ~= 2.85, tau* ~= 0.419, which does cross it. See
	// task-8-report.md for the verified numbers.
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.9, Delta: 0.9, Pf: 0.9}
	got, source := NewTuner(1.0).RMax(2, 4, cfg)
	if got >= 1.0/4 {
		t.Fatalf("RMax = %g, want strictly below 1/deg(s) = %g", got, 0.25)
	}
	if source != "tuned:ceiling" {
		t.Fatalf("source = %q, want tuned:ceiling", source)
	}
}

// A dangling source (out-degree 0) must still get the per-source ceiling.
// RMax's srcDegree>0 guard used to skip the ceiling entirely for it, while
// the push loop's own deg() treats a dangling vertex as degree 1 -- the two
// disagreed, and the ceiling silently stopped protecting exactly the
// vertex it exists to protect. c = 0.01 with delta = pf = 1 pushes tau*
// well past 1 (a walk step costing far less than a push edge is plausible:
// a push edge is a map update, a walk step is an array index), so this
// reaches the gap.
func TestTunerCeilingAppliesToDanglingSource(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.9, Delta: 1, Pf: 1}
	got, source := NewTuner(0.01).RMax(1, 0, cfg)
	if got >= 1.0 {
		t.Fatalf("RMax = %g, want strictly below 1/deg(s) = 1 for a dangling source", got)
	}
	if source != "tuned:ceiling" {
		t.Fatalf("source = %q, want tuned:ceiling", source)
	}
}

// A pathological MEASURED cost ratio is clamped at the input, at both ends,
// and the clamp is named in the source so an operator can see the
// measurement was not trusted. This replaces the old r_max floor of
// 1/(8m): that floor bound on ordinary graphs at ordinary c (it binds when
// 8 < sqrt(c*W/m), which on a 20000-vertex power-law fixture is c >= 2)
// and its binding threshold scales as 1/sqrt(avg_degree), so no fixed
// constant could be right across graphs.
func TestTunerClampsThePathologicalCostRatioAtBothEnds(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	const m = uint64(1e6)
	// srcDegree 1 puts the per-source ceiling at ~1, far above every tau
	// below, so these assertions are about the cost-ratio clamp alone.
	const deg = 1

	hi, hiSrc := NewTuner(1e12).RMax(m, deg, cfg)
	if want := 1 / math.Sqrt(maxCostRatio*float64(m)*WalkBudget(cfg)); math.Abs(hi-want)/want > 1e-12 {
		t.Fatalf("RMax = %g, want tau* at the clamped c = %g", hi, want)
	}
	if hiSrc != "tuned:c-clamped-high" {
		t.Fatalf("source = %q, want tuned:c-clamped-high", hiSrc)
	}

	lo, loSrc := NewTuner(1e-12).RMax(m, deg, cfg)
	if want := 1 / math.Sqrt(minCostRatio*float64(m)*WalkBudget(cfg)); math.Abs(lo-want)/want > 1e-12 {
		t.Fatalf("RMax = %g, want tau* at the clamped c = %g", lo, want)
	}
	if loSrc != "tuned:c-clamped-low" {
		t.Fatalf("source = %q, want tuned:c-clamped-low", loSrc)
	}

	// The clamp is on the ratio itself, so it also bounds the online push
	// guard's projection, not just the threshold.
	if got := NewTuner(1e12).CostRatio(); got != maxCostRatio {
		t.Fatalf("CostRatio = %g, want the clamped %g", got, maxCostRatio)
	}
	if got := NewTuner(1e-12).CostRatio(); got != minCostRatio {
		t.Fatalf("CostRatio = %g, want the clamped %g", got, minCostRatio)
	}
}

// There is no floor on tau itself any more: an in-range c is passed through
// to Equation 10 untouched even when it lands far below the 1/(8m) the old
// floor would have imposed. This is the assertion that would fail if the
// floor were ever reintroduced.
func TestTunerHasNoRMaxFloor(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.5, Delta: 1e-6, Pf: 1e-6}
	const m = uint64(1e6)
	got, source := NewTuner(maxCostRatio).RMax(m, 1, cfg)
	if want := 1 / math.Sqrt(maxCostRatio*float64(m)*WalkBudget(cfg)); math.Abs(got-want)/want > 1e-12 {
		t.Fatalf("RMax = %g, want the unclamped Eq.10 value %g", got, want)
	}
	if oldFloor := 1 / (8.0 * float64(m)); !(got < oldFloor) {
		t.Fatalf("RMax = %g is not below the old 1/(8m) floor %g: the fixture no longer "+
			"reaches the region the floor used to distort", got, oldFloor)
	}
	if source != "tuned" {
		t.Fatalf("source = %q, want tuned: an in-range c is not a clamp", source)
	}
}

// A clamped cost ratio and the per-source ceiling are independent facts, so
// a run that hits both must report both. An operator reading only
// "tuned:ceiling" would not know the measurement was thrown away.
func TestTunerReportsAClampedCostRatioAlongsideTheCeiling(t *testing.T) {
	cfg := SSPPRConfig{Alpha: 0.2, Epsilon: 0.9, Delta: 1, Pf: 1}
	got, source := NewTuner(1e-12).RMax(1, 4, cfg)
	if got >= 1.0/4 {
		t.Fatalf("RMax = %g, want strictly below 1/deg(s) = 0.25", got)
	}
	if source != "tuned:c-clamped-low:ceiling" {
		t.Fatalf("source = %q, want tuned:c-clamped-low:ceiling", source)
	}
}

// A pinned tuner must not drift: reproducibility is why tests and the bench
// pin c at all.
func TestPinnedTunerIgnoresObservations(t *testing.T) {
	tn := NewTuner(3.0)
	tn.Observe(Result{
		PushEdges: 1000, WalkSteps: 1000,
		PushDuration: time.Second, WalkDuration: 100 * time.Second,
	})
	if got := tn.CostRatio(); got != 3.0 {
		t.Fatalf("pinned CostRatio drifted to %g", got)
	}
}

// A learning tuner moves toward the observed ratio.
func TestLearningTunerFollowsObservations(t *testing.T) {
	tn := NewLearningTuner()
	start := tn.CostRatio()
	for i := 0; i < 40; i++ {
		tn.Observe(Result{
			PushEdges: 1000, WalkSteps: 1000,
			PushDuration: time.Second, WalkDuration: 10 * time.Second,
		})
	}
	got := tn.CostRatio()
	if !(got > start) {
		t.Fatalf("CostRatio did not rise toward 10: %g -> %g", start, got)
	}
	if got > 10.5 {
		t.Fatalf("CostRatio overshot: %g", got)
	}
}

// Degenerate observations must not poison the EWMA with Inf or NaN.
func TestLearningTunerIgnoresDegenerateObservations(t *testing.T) {
	tn := NewLearningTuner()
	before := tn.CostRatio()
	tn.Observe(Result{})                                         // all zero
	tn.Observe(Result{PushEdges: 10, PushDuration: time.Second}) // no walks
	if got := tn.CostRatio(); got != before || math.IsNaN(got) || math.IsInf(got, 0) {
		t.Fatalf("CostRatio = %g after degenerate observations, want %g", got, before)
	}
}

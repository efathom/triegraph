package analytics

import (
	"math"
	"sync"
)

// WalkBudget is W, the number of random walks per unit of residue
// (arXiv:1908.10583, Algorithm 2 lines 4 and 7 with r_sum cancelled):
//
//	omega   = r_sum * (2eps/3 + 2) * log(2/pf) / (eps^2 * delta)
//	omega_i = ceil( r(s,v_i) * omega / r_sum )  =  ceil( r(s,v_i) * W )
//
// There is NO vertex-count factor. An earlier version of fora.go multiplied
// by n, which at the conventional delta = 1/n drew n times more walks than
// the guarantee requires -- invisible in the n=60 and n=2000 tests, because
// over-sampling never fails an accuracy band, and ruinous at scale.
func WalkBudget(cfg SSPPRConfig) float64 {
	return (2*cfg.Epsilon/3 + 2) * math.Log(2/cfg.Pf) /
		(cfg.Epsilon * cfg.Epsilon * cfg.Delta)
}

// RMaxClosed is the paper's Equation 10 (section 3.2): the r_max that
// minimises O(1/r_max + m*r_max*W) by Lagrange multipliers,
//
//	r_max = (eps/sqrt(m)) * sqrt(delta / ((2eps/3+2)*log(2/pf))) = 1/sqrt(m*W)
//
// m is the EDGE count, and alpha does not appear -- the push term the
// balance uses is O(1/r_max), with no alpha in it. fora.go previously
// substituted the vertex count for m and multiplied by alpha, making its
// threshold wrong by sqrt(alpha*m/n): about 4.5x too high at average degree
// 100 and 0.63x at average degree 2.
//
// r_max is a pure cost knob: the epsilon/p_f guarantee holds for any value,
// because omega_i is computed from whatever residue actually remains. So a
// degenerate m degrades cost, never correctness -- m == 0 falls back to 1
// rather than returning +Inf, which would mark every vertex inactive and
// skip the push phase entirely.
func RMaxClosed(m uint64, cfg SSPPRConfig) float64 {
	if m == 0 {
		m = 1
	}
	return 1 / math.Sqrt(float64(m)*WalkBudget(cfg))
}

// minCostRatio and maxCostRatio bound the MEASURED cost ratio. Everything
// downstream -- tau* and the online push guard both -- reads c through
// CostRatio, so bounding it here is the only clamp either needs.
//
// This replaces an r_max floor of 1/(F*m) with F = 8. That floor was the
// wrong SHAPE, not the wrong constant. Substituting tau* = 1/sqrt(c*m*W),
// it binds exactly when
//
//	F < sqrt(c*W/m)
//
// and W scales with the vertex count while m scales with n*avg_degree, so
// the binding threshold scales as 1/sqrt(avg_degree): no fixed F is right
// across graphs. Measured on a 20000-vertex power-law fixture (m = 59583,
// W = 1.978e6, so sqrt(W/m) = 5.76) it bound from c = 2 upward and made
// the run do 1.86x the empirical minimum abstract work at c = 8 and 2.91x
// at c = 16 -- while measured push work saturated around 2000 edges (it
// reached 2032 at a tau three orders of magnitude BELOW tau*), which is
// two to three orders of magnitude below the 8m = 476664 edges the floor
// was nominally sized against. Bounding the input instead gives tau* >= 1/sqrt(maxCostRatio *
// m * W) for free, with no graph-dependent constant in it.
//
// The range is three orders of magnitude either side of parity because c
// is a ratio of two in-process constant-time operations -- a walk step is
// an rng draw plus an indexed read of a pinned run; a push edge is a map
// update plus a heap push -- and no real implementation of those differs
// by more than that. A measurement outside it is an artifact (a GC pause
// or a page-fault storm landing wholly in one phase), and feeding an
// artifact to Equation 10 is what the clamp exists to stop. Runaway push
// work is NOT what this defends against: the online budget check in the
// push loop does that, from measured work rather than a constant.
const (
	minCostRatio = 1e-3
	maxCostRatio = 1e3
)

// ewmaWeight is the weight of the newest observation in the cost-ratio
// EWMA. Low enough that one anomalous run cannot move the threshold much.
const ewmaWeight = 0.1

// guardInterval is how many pops pass between online budget checks. Large
// enough that the projection is not recomputed per pop, small enough that
// the push can still stop early. 64 is defensible because it is a handful
// of heap operations -- cheap relative to a check that walks two float
// multiplies -- while still keeping the worst-case overrun (pops done
// between one check and the next) a rounding error against the total push
// work of any graph the push phase is meant to run against.
const guardInterval = 64

// Tuner turns the paper's Equation 10 into a policy, by supplying the one
// quantity the equation assumes: c, the cost of a walk step relative to a
// push edge. Equation 10 implicitly fixes c = 1 by counting them as equal
// work; measuring it is this type's entire contribution.
//
//	tau* = 1 / sqrt(c * m * W)
//
// It is a value, not process-global state, deliberately. A cost ratio that
// drifts over a process's lifetime makes the same query do different work
// on its tenth call than its first, which would make the recall gate flaky
// and any bug report unreproducible. Tests and cmd/bench construct a pinned
// Tuner; production constructs a learning one.
type Tuner struct {
	mu    sync.Mutex
	c     float64
	learn bool
}

// NewTuner returns a Tuner pinned at costRatio (<= 0 means 1). The pinned
// value is still read through CostRatio, so it is subject to the same
// [minCostRatio, maxCostRatio] range as a learned one.
func NewTuner(costRatio float64) *Tuner {
	if costRatio <= 0 {
		costRatio = 1
	}
	return &Tuner{c: costRatio}
}

// NewLearningTuner returns a Tuner seeded at c = 1 that folds each run's
// measured ratio into an EWMA.
func NewLearningTuner() *Tuner { return &Tuner{c: 1, learn: true} }

// CostRatio is the cost ratio every consumer should use: the measured
// value clamped to [minCostRatio, maxCostRatio]. The clamp lives at the
// READ rather than in Observe on purpose -- the EWMA keeps the raw value,
// so one anomalous run that pushed c out of range decays back out of it
// instead of being permanently latched at the bound.
func (t *Tuner) CostRatio() float64 {
	c, _ := t.costRatio()
	return c
}

// costRatio is CostRatio plus which end of the range the clamp hit: 0 for
// none, -1 clamped up from below, +1 clamped down from above. RMax needs
// the second value to name the clamp in its source string.
func (t *Tuner) costRatio() (float64, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.c < minCostRatio:
		return minCostRatio, -1
	case t.c > maxCostRatio:
		return maxCostRatio, +1
	}
	return t.c, 0
}

// RMax returns the threshold and names where it came from. The source is
// built from two independent facts, so that a clamp is visible in the
// counters rather than silently retuned:
//
//   - the cost ratio: "tuned", "tuned:c-clamped-low" or
//     "tuned:c-clamped-high", naming a measurement that fell outside
//     [minCostRatio, maxCostRatio];
//   - the per-source ceiling, appended as ":ceiling" when it bound.
//
// There is deliberately no floor on tau itself. Bounding c bounds tau from
// below at 1/sqrt(maxCostRatio*m*W) already, and the old 1/(8m) floor was
// mis-shaped -- see minCostRatio.
//
// srcDegree is the source vertex's out-degree, which sets the per-source
// ceiling: at tau >= 1/deg(s) the source itself is never active, the push
// phase does nothing, and FORA degrades to plain Monte Carlo. A global
// ceiling cannot express that, because deg(s) varies per query. It is the
// one clamp that is structurally motivated rather than a guard on a
// measurement, so it stays.
func (t *Tuner) RMax(m uint64, srcDegree int, cfg SSPPRConfig) (float64, string) {
	if m == 0 {
		m = 1
	}
	// srcDegree below 1 (a dangling source reported as out-degree 0) is
	// clamped to 1, matching the push loop's own deg() convention in
	// fora.go, which treats a dangling vertex as one edge (to the source)
	// rather than zero. Without this clamp, a dangling source's ceiling of
	// 1/0 would need a separate guard, and getting that guard wrong -- as a
	// prior version of this function did, skipping the ceiling entirely
	// below srcDegree > 0 -- silently stops protecting exactly the vertex
	// the ceiling exists to protect.
	if srcDegree < 1 {
		srcDegree = 1
	}
	c, clamped := t.costRatio()
	tau := 1 / math.Sqrt(c*float64(m)*WalkBudget(cfg))

	source := "tuned"
	switch clamped {
	case -1:
		source = "tuned:c-clamped-low"
	case +1:
		source = "tuned:c-clamped-high"
	}
	// Strictly below 1/deg(s): at exactly 1/deg(s) the source's initial
	// residue of 1 gives priority 1/deg(s), which is not > tau.
	if ceiling := (1 / float64(srcDegree)) * (1 - 1e-9); tau > ceiling {
		return ceiling, source + ":ceiling"
	}
	return tau, source
}

// Observe folds one run's measured cost ratio into the EWMA. A pinned Tuner
// ignores it. Degenerate runs -- no pushes, no walks, or a zero-duration
// phase -- are dropped rather than allowed to put Inf or NaN into c, which
// would then produce a nonsense threshold on every later query.
//
// The EWMA holds the RAW ratio; the [minCostRatio, maxCostRatio] range is
// applied by CostRatio at every read. See CostRatio for why.
func (t *Tuner) Observe(res Result) {
	if !t.learn {
		return
	}
	if res.PushEdges == 0 || res.WalkSteps == 0 ||
		res.PushDuration <= 0 || res.WalkDuration <= 0 {
		return
	}
	// A run that served any walk from a pre-sampled table measured the table,
	// not the walk: WalkDuration covers cache lookups that took no steps, so
	// WalkDuration/WalkSteps overstates the per-step cost, and the ratio
	// learned from it would move work onto the push phase on the strength of
	// a number about something else. Refuse the sample rather than skew the
	// EWMA with it.
	if res.TabledWalks > 0 {
		return
	}
	perWalk := float64(res.WalkDuration) / float64(res.WalkSteps)
	perPush := float64(res.PushDuration) / float64(res.PushEdges)
	ratio := perWalk / perPush
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.c = (1-ewmaWeight)*t.c + ewmaWeight*ratio
}

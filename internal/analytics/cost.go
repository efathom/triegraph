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

// pushBudgetFactor bounds total push work at pushBudgetFactor*m edge
// traversals, via the r_max floor 1/(pushBudgetFactor*m). Push cost is
// O(1/r_max), so the floor is what stops a pathological measured cost ratio
// -- a run whose walk phase happened to fault in cold pages, say -- from
// turning the push into a whole-graph scan. 8 is defensible because it caps
// the push at a small constant number of full-graph edge passes -- the same
// order of cost as a handful of BFS sweeps, not a runaway multiple of it --
// while still leaving room for the several push passes a well-tuned c
// legitimately needs on a skewed residue distribution.
const pushBudgetFactor = 8.0

// ewmaWeight is the weight of the newest observation in the cost-ratio
// EWMA. Low enough that one anomalous run cannot move the threshold much.
const ewmaWeight = 0.1

// guardInterval is how many pops pass between online budget checks. Large
// enough that the projection is not recomputed per pop, small enough that
// the push can still stop early. 64 is defensible because it is a handful
// of heap operations -- cheap relative to a check that walks two float
// multiplies -- while still keeping the worst-case overrun (pops done
// between one check and the next) far below the pushBudgetFactor*m ceiling
// on any graph the push phase is meant to run against.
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

// NewTuner returns a Tuner pinned at costRatio (<= 0 means 1).
func NewTuner(costRatio float64) *Tuner {
	if costRatio <= 0 {
		costRatio = 1
	}
	return &Tuner{c: costRatio}
}

// NewLearningTuner returns a Tuner seeded at c = 1 that folds each run's
// measured ratio into an EWMA.
func NewLearningTuner() *Tuner { return &Tuner{c: 1, learn: true} }

func (t *Tuner) CostRatio() float64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.c
}

// RMax returns the threshold and names where it came from. source is
// "tuned", "tuned:floor" or "tuned:ceiling"; a clamped run is visible in
// the counters rather than silently retuned.
//
// srcDegree is the source vertex's out-degree, which sets the per-source
// ceiling: at tau >= 1/deg(s) the source itself is never active, the push
// phase does nothing, and FORA degrades to plain Monte Carlo. A global
// ceiling cannot express that, because deg(s) varies per query.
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
	tau := 1 / math.Sqrt(t.CostRatio()*float64(m)*WalkBudget(cfg))

	if floor := 1 / (pushBudgetFactor * float64(m)); tau < floor {
		return floor, "tuned:floor"
	}
	// Strictly below 1/deg(s): at exactly 1/deg(s) the source's initial
	// residue of 1 gives priority 1/deg(s), which is not > tau.
	if ceiling := (1 / float64(srcDegree)) * (1 - 1e-9); tau > ceiling {
		return ceiling, "tuned:ceiling"
	}
	return tau, "tuned"
}

// Observe folds one run's measured cost ratio into the EWMA. A pinned Tuner
// ignores it. Degenerate runs -- no pushes, no walks, or a zero-duration
// phase -- are dropped rather than allowed to put Inf or NaN into c, which
// would then produce a nonsense threshold on every later query.
func (t *Tuner) Observe(res Result) {
	if !t.learn {
		return
	}
	if res.PushEdges == 0 || res.WalkSteps == 0 ||
		res.PushDuration <= 0 || res.WalkDuration <= 0 {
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

package plan

import (
	"sort"
	"strings"

	"triegraph/internal/cypher"
)

// EstimateRows is the cardinality estimate for a subtree. M1 uses
// independence assumptions throughout: histograms and correlation land
// with the M2 stats work (spec §4.4).
func EstimateRows(n Node, s Stats) float64 {
	switch t := n.(type) {
	case nil:
		return 1
	case *Scan:
		if t.Label == 0 {
			t.Est = s.TotalVertices()
		} else {
			t.Est = s.LabelCount(t.Label)
		}
		return t.Est
	case *ProcedureCall:
		// Every procedure here computes one number per vertex, so its row
		// count is the vertex count — unless a top-k was pushed into it, in
		// which case the fragments were told to return only that many.
		if t.TopK != nil {
			t.Est = float64(t.TopK.K)
		} else {
			t.Est = s.TotalVertices()
		}
		return t.Est
	case *ExpandOp:
		in := EstimateRows(t.Input, s)
		t.Est = in * fanout(t.Types, t.Dir, s)
		return t.Est
	case *Intersect:
		// An intersection is at most the smallest leg and typically far
		// smaller; the AGM bound is what makes WCOJ worth choosing here
		// (spec §8.4). Use the min leg scaled by a selectivity constant.
		in := EstimateRows(t.Input, s)
		smallest := 0.0
		for i, leg := range t.Via {
			f := fanout(leg.Types, leg.Dir, s)
			if i == 0 || f < smallest {
				smallest = f
			}
		}
		t.Est = in * smallest * intersectSelectivity
		return t.Est
	case *ProductOp:
		return EstimateRows(t.Left, s) * EstimateRows(t.Right, s)
	case *FilterOp:
		return EstimateRows(t.Input, s) * filterSelectivity(t.Pred)
	case *LabelFilter:
		in := EstimateRows(t.Input, s)
		sel := 1.0
		for _, l := range t.Labels {
			sel *= minf(1, s.LabelCount(l)/maxf(1, s.TotalVertices()))
		}
		return maxf(1, in*sel)
	case *RelUnique:
		// Uniqueness removes the degenerate matches only; it barely moves
		// the estimate.
		return EstimateRows(t.Input, s)
	case *AggregateOp:
		in := EstimateRows(t.Input, s)
		if len(t.GroupBy) == 0 {
			return 1
		}
		return maxf(1, in/10) // assume 10 rows per group absent histograms
	case *LimitOp:
		in := EstimateRows(t.Input, s)
		if t.Take >= 0 {
			return minf(in, float64(t.Take))
		}
		return in
	default:
		var out float64 = 1
		for _, c := range n.children() {
			out = EstimateRows(c, s)
		}
		return out
	}
}

// intersectSelectivity is how much of the smallest leg survives the
// intersection. 0.1 is a placeholder pending the M2 triple-count stats;
// it only has to be small enough that WCOJ looks cheaper than the
// Cartesian intermediate a binary plan would build.
const intersectSelectivity = 0.1

func fanout(types []uint16, dir cypher.Direction, s Stats) float64 {
	total := 0.0
	for _, t := range types {
		switch dir {
		case cypher.DirIn:
			total += s.AvgInDegree(t)
		case cypher.DirBoth:
			total += s.AvgOutDegree(t) + s.AvgInDegree(t)
		default:
			total += s.AvgOutDegree(t)
		}
	}
	if total <= 0 {
		return 1
	}
	return total
}

// filterSelectivity is the fraction of rows a predicate keeps. The
// constants follow the classic System-R defaults; equality on an indexed
// property is refined once histograms exist.
func filterSelectivity(e cypher.Expr) float64 {
	switch t := e.(type) {
	case *cypher.Comparison:
		if t.Op == "=" {
			return 0.01
		}
		return 0.33
	case *cypher.Binary:
		switch t.Op {
		case "AND":
			return filterSelectivity(t.L) * filterSelectivity(t.R)
		case "OR":
			a, b := filterSelectivity(t.L), filterSelectivity(t.R)
			return a + b - a*b
		}
		return 0.5
	case *cypher.Unary:
		if t.Op == "NOT" {
			return 1 - filterSelectivity(t.X)
		}
		return 0.5
	case *cypher.IsNull, *cypher.In, *cypher.StringExpr, *cypher.LabelCheck:
		return 0.1
	default:
		return 0.5
	}
}

// VEO returns the variable elimination order for one connected component:
// anchor on the rarest label, then repeatedly take the cheapest variable
// that is ADJACENT to what is already bound (spec §8.4).
//
// Adjacency is the part that matters for correctness, not just cost. An
// order chosen on cardinality alone can jump to a variable with no bound
// neighbour, and a variable with no bound neighbour cannot be reached by
// expansion at all — the planner would have to anchor it separately and
// cross-product it back, which is both slow and easy to get wrong.
//
// Among adjacent candidates, one with two or more bound neighbours wins:
// it binds by intersection, which is bounded by the smallest neighbourhood
// instead of multiplying the intermediate.
// tightlyBound reports which variables an equality predicate pins to a
// constant. See VEO for what it is used for.
func tightlyBound(preds []cypher.Expr) map[string]bool {
	out := map[string]bool{}
	var walkPred func(cypher.Expr)
	walkPred = func(e cypher.Expr) {
		switch x := e.(type) {
		case *cypher.Binary:
			// Only AND: under OR neither side is guaranteed, so a
			// disjunct pins nothing.
			if strings.EqualFold(x.Op, "AND") {
				walkPred(x.L)
				walkPred(x.R)
			}
		case *cypher.Comparison:
			if x.Op != "=" {
				return
			}
			if v, ok := pinnedVar(x.L, x.R); ok {
				out[v] = true
			}
			if v, ok := pinnedVar(x.R, x.L); ok {
				out[v] = true
			}
		}
	}
	for _, pr := range preds {
		walkPred(pr)
	}
	return out
}

// pinnedVar reports the variable in `prop` when it is a property access
// compared against something constant. A comparison against another
// variable's property constrains a join, not a single variable, and pins
// nothing.
func pinnedVar(prop, other cypher.Expr) (string, bool) {
	pa, ok := prop.(*cypher.Property)
	if !ok {
		return "", false
	}
	v, ok := pa.Base.(*cypher.Variable)
	if !ok {
		return "", false
	}
	switch other.(type) {
	case *cypher.Literal, *cypher.Parameter:
		return v.Name, true
	}
	return "", false
}

// VEO orders the variables of a component: which one anchors, and in what
// order the rest are bound.
//
// `tight` names the variables an equality predicate pins to a constant,
// and those sort ahead of every unpinned variable regardless of label
// cardinality. Pinning collapses everything downstream: the scan yields
// exactly one row, so the anchor costs a label scan and nothing more,
// while an unpinned anchor pays its own scan AND the fan-out of every
// expansion off it. A linear cost once beats a multiplicative one.
//
// Both halves of that were measured, not assumed. The seeded LDBC IC7 and
// IC8 name two :Person variables each, so cardinality could not separate
// them and the anchor fell to whichever the user wrote first: IC8's
// pinned variable came first and filtered at 600 rows, IC7's came last
// and filtered after expanding 47,914, costing 207 ms against 1.3 ms.
// And IC3 took 4.2 s at SF1 because :City (1,343) is rarer than :Person
// (11,000), so a rarity-first rule anchored on City and expanded every
// entity located in every city before applying a predicate selecting one
// person.
//
// The remaining cost is the pinned scan itself, which still reads the
// whole label because no property index exists. That is what an ext-id
// seek removes.
func VEO(p *Pattern, names []string, bound map[string]bool, s Stats, tight map[string]bool) []string {
	remaining := make([]string, 0, len(names))
	for _, v := range names {
		if !bound[v] {
			remaining = append(remaining, v)
		}
	}
	// Pinned first, then cheapest-first; stable, so the written order is
	// the last tiebreak.
	sort.SliceStable(remaining, func(i, j int) bool {
		if ti, tj := tight[remaining[i]], tight[remaining[j]]; ti != tj {
			return ti
		}
		return cardOf(p, remaining[i], s) < cardOf(p, remaining[j], s)
	})

	// Work on a copy of the bound set: VEO decides an order, it does not
	// bind anything.
	seen := make(map[string]bool, len(bound))
	for v := range bound {
		seen[v] = true
	}
	out := make([]string, 0, len(remaining))
	for len(remaining) > 0 {
		pick := -1
		bestLegs := 0
		for i, v := range remaining {
			legs := len(legsInto(v, p, seen))
			if legs == 0 {
				continue
			}
			if pick < 0 || legs > bestLegs {
				pick, bestLegs = i, legs
			}
		}
		if pick < 0 {
			// Nothing adjacent: the component's anchor. `remaining` is
			// sorted cheapest-first, so index 0 is the rarest label.
			pick = 0
		}
		v := remaining[pick]
		out = append(out, v)
		seen[v] = true
		remaining = append(remaining[:pick], remaining[pick+1:]...)
	}
	return out
}

func cardOf(p *Pattern, v string, s Stats) float64 {
	labels := p.Labels[v]
	if len(labels) == 0 {
		return s.TotalVertices()
	}
	// Independent-label assumption: each extra label narrows by its own
	// share of the partition.
	est := s.LabelCount(labels[0])
	for _, l := range labels[1:] {
		est *= minf(1, s.LabelCount(l)/maxf(1, s.TotalVertices()))
	}
	return maxf(1, est)
}

// SCCs and IsCyclic are re-exported through the pattern graph so callers
// (and tests) can reason about cyclicity without importing core/pattern.
func (p *Pattern) SCCs() [][]int         { g := p.Graph(); return g.SCCs() }
func (p *Pattern) IsCyclic(s []int) bool { g := p.Graph(); return g.IsCyclic(s) }

func minf(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

func maxf(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

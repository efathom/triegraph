package plan

import (
	"fmt"
	"sort"

	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
)

// planMatch is the optimizing lowering of a MATCH clause: it splits the
// pattern into connected components, anchors each on its rarest label,
// orders the rest so that every step has something bound to expand from,
// and routes multi-leg bindings to Intersect.
//
// Two invariants drive the shape, and both were learned the hard way:
//
//   - Every variable in the pattern ends up in the plan. A component with
//     nothing already bound cannot be reached by expansion, so it is planned
//     on its own and joined with a cross product — never dropped.
//   - Every relationship in the pattern ends up in the plan. A variable with
//     two or more bound neighbours becomes an Intersect over all of them,
//     not an Expand along one.
func (b *builder) planMatch(in Node, m *cypher.Match) (Node, error) {
	// OPTIONAL MATCH lowers to the same inner-join shape as MATCH below,
	// which would silently drop every left row with no match. The Optional
	// operator exists, but driving it needs a correlated subplan per left
	// row — not a small wiring — so refuse loudly instead.
	if m.Optional {
		return nil, fmt.Errorf("plan: OPTIONAL MATCH is not supported yet")
	}
	p, err := PatternGraph(m, b.cat)
	if err != nil {
		return nil, err
	}
	if len(p.Vars) == 0 {
		return in, nil
	}

	// The predicate set: the clause's WHERE plus every inline `{k: v}` map.
	// Split into conjuncts once, here, so nothing rewrites the caller's AST.
	var preds []cypher.Expr
	preds = append(preds, p.Props...)
	if m.Where != nil {
		preds = append(preds, conjuncts(m.Where)...)
	}
	pend := &pending{preds: preds, done: make([]bool, len(preds))}

	bound := map[string]bool{}
	for v := range b.bound {
		bound[v] = true
	}

	cur := in
	for _, comp := range components(p) {
		if seededBy(p, comp, bound) {
			// The component touches something already bound, so it extends
			// the plan we have rather than standing alone.
			cur = b.planComponent(p, comp, bound, cur, pend)
		} else {
			sub := b.planComponent(p, comp, bound, nil, pend)
			if cur == nil {
				cur = sub
			} else {
				cur = &ProductOp{Left: cur, Right: sub}
			}
		}
		cur = pend.emitReady(cur, bound)
	}

	// A relationship variable is bound only by an Expand, which walks edge
	// rows. One that ended up on an intersection leg (or on no leg at all)
	// has no edge identity in the row; refuse it rather than bind null.
	for _, rv := range p.RelVars {
		if !bound[rv] {
			return nil, errRelVar(rv)
		}
	}

	// Cypher's relationship isomorphism: distinct pattern relationships must
	// bind distinct edges.
	if len(p.Edges) > 1 {
		cur = &RelUnique{Input: cur, Rels: relsWithVars(p)}
	}
	// Anything still unemitted references a variable this MATCH never binds;
	// it is checked once at the top.
	for i, pr := range pend.preds {
		if !pend.done[i] {
			cur = &FilterOp{Input: cur, Pred: pr}
			pend.done[i] = true
		}
	}
	return cur, nil
}

// pending is the MATCH's predicate set and which conjuncts have been
// emitted. It exists so pushdown can happen the moment a variable binds,
// rather than once per component — a predicate that only needs the anchor
// belongs directly above the anchor scan.
type pending struct {
	preds []cypher.Expr
	done  []bool
}

// emitReady emits a Filter for every predicate whose variables are now all
// bound, marking it done. It never rewrites the statement it was given.
func (p *pending) emitReady(in Node, bound map[string]bool) Node {
	cur := in
	for i, pr := range p.preds {
		if p.done[i] || !varsBound(pr, bound) {
			continue
		}
		cur = &FilterOp{Input: cur, Pred: pr}
		p.done[i] = true
	}
	return cur
}

// relsWithVars rewrites edge endpoints from indices to names once, and
// orients each one along the edge's own direction, so the uniqueness check
// compares like with like.
//
// The orientation matters: `(y)<-[:R]-(z)` is stored as From=y, To=z with
// DirIn, but the edge it matches runs z->y. Comparing the pattern's written
// endpoint order instead of the edge's would make that relationship look
// different from `(z)-[:R]->(y)`, and two patterns that are the same edge
// would both be allowed to match it.
func relsWithVars(p *Pattern) []RelRef {
	out := make([]RelRef, 0, len(p.Edges))
	for _, e := range p.Edges {
		from, to := p.Vars[e.From], p.Vars[e.To]
		if e.Dir == cypher.DirIn {
			from, to = to, from
		}
		out = append(out, RelRef{
			From:  from,
			To:    to,
			Types: e.Types,
			Both:  e.Dir == cypher.DirBoth,
			Var:   e.Var,
		})
	}
	return out
}

// seededBy reports whether any variable of the component is already bound,
// which is what lets the component extend the existing plan by expansion
// instead of needing its own anchor scan and a cross product.
func seededBy(p *Pattern, comp []int, bound map[string]bool) bool {
	for _, ix := range comp {
		if bound[p.Vars[ix]] {
			return true
		}
	}
	return false
}

// planComponent plays out one connected component on top of `in`, which is
// nil for a component that has to start with its own anchor scan.
func (b *builder) planComponent(p *Pattern, comp []int, bound map[string]bool,
	in Node, pend *pending) Node {
	names := make([]string, len(comp))
	for i, ix := range comp {
		names[i] = p.Vars[ix]
	}
	cur := in
	order := VEO(p, names, bound, b.stats, tightlyBound(pend.preds))
	for _, v := range order {
		if bound[v] {
			continue
		}
		legs := legsInto(v, p, bound)
		switch {
		case cur == nil || len(legs) == 0:
			// An anchor. `cur == nil` is the component's first variable;
			// len(legs) == 0 inside a component only happens when VEO could
			// not keep the order connected, and a product is still correct.
			s := &Scan{Var: v, Label: driveLabel(p.Labels[v])}
			if cur == nil {
				cur = s
			} else {
				cur = &ProductOp{Left: cur, Right: s}
			}
		case len(legs) == 1:
			cur = &ExpandOp{Input: cur, From: legs[0].Var, To: v,
				Types: legs[0].Types, Dir: legs[0].Dir, Rel: legs[0].Rel}
			if r := legs[0].Rel; r != "" {
				bound[r] = true
				b.bound[r] = true
				b.rels[r] = true
			}
		default:
			// Two or more bound neighbours: the intersection of their
			// adjacency is exactly the conjunction of those relationships.
			cur = &Intersect{Input: cur, Bind: v, Via: legs}
		}
		// A label constrains the variable however it was bound, so the check
		// goes on every variable, not just the anchor.
		if ls := nonDriveLabels(p.Labels[v], cur); len(ls) > 0 {
			cur = &LabelFilter{Input: cur, Var: v, Labels: ls}
		}
		bound[v] = true
		b.bound[v] = true
		// Push every predicate down the moment its variables are all bound,
		// so a filter on the anchor sits directly above the anchor scan.
		cur = pend.emitReady(cur, bound)
	}
	return cur
}

// extIDSeeks rewrites `Filter(Scan(v:L), v.<extID> = k)` into a point
// lookup through the ext-id dictionary.
//
// It runs as a pass over the finished plan rather than inside
// planComponent because that is where the shape is guaranteed: the anchor
// scan is emitted first and the predicate is pushed onto it immediately
// after (see pending.emitReady), so by the time the tree is built the two
// are adjacent, and a pass matching that pair cannot be fooled by a
// predicate that happens to mention the anchor but was not pushed there.
func extIDSeeks(n Node, cat catalog.Catalog) Node {
	if _, ok := cat.PropID(catalog.ExternalIDProp); !ok {
		return n // nothing in this graph carries an external id
	}
	name := catalog.ExternalIDProp
	return rewrite(n, func(x Node) Node {
		f, ok := x.(*FilterOp)
		if !ok {
			return x
		}
		sc, ok := f.Input.(*Scan)
		if !ok || sc.Label == 0 {
			return x
		}
		cmp, ok := f.Pred.(*cypher.Comparison)
		if !ok || cmp.Op != "=" {
			return x
		}
		for _, sides := range [2][2]cypher.Expr{{cmp.L, cmp.R}, {cmp.R, cmp.L}} {
			prop, other := sides[0], sides[1]
			pa, ok := prop.(*cypher.Property)
			if !ok || pa.Prop != name {
				continue
			}
			v, ok := pa.Base.(*cypher.Variable)
			if !ok || v.Name != sc.Var {
				continue
			}
			switch other.(type) {
			case *cypher.Literal, *cypher.Parameter:
				return &ExtIDSeek{Var: sc.Var, Label: sc.Label, ExtID: other}
			}
		}
		return x
	})
}

// rewrite applies fn bottom-up, rebuilding only the nodes whose children
// changed.
func rewrite(n Node, fn func(Node) Node) Node {
	switch t := n.(type) {
	case *FilterOp:
		t.Input = rewrite(t.Input, fn)
	case *ExpandOp:
		t.Input = rewrite(t.Input, fn)
	case *Intersect:
		t.Input = rewrite(t.Input, fn)
	case *LabelFilter:
		t.Input = rewrite(t.Input, fn)
	case *RelUnique:
		t.Input = rewrite(t.Input, fn)
	case *ProjectOp:
		t.Input = rewrite(t.Input, fn)
	case *AggregateOp:
		t.Input = rewrite(t.Input, fn)
	case *SortOp:
		t.Input = rewrite(t.Input, fn)
	case *LimitOp:
		t.Input = rewrite(t.Input, fn)
	case *UnwindOp:
		t.Input = rewrite(t.Input, fn)
	case *MergeOp:
		if t.Input != nil {
			t.Input = rewrite(t.Input, fn)
		}
	case *CreateOp:
		if t.Input != nil {
			t.Input = rewrite(t.Input, fn)
		}
	case *SetOp:
		if t.Input != nil {
			t.Input = rewrite(t.Input, fn)
		}
	case *RemoveOp:
		if t.Input != nil {
			t.Input = rewrite(t.Input, fn)
		}
	case *DeleteOp:
		if t.Input != nil {
			t.Input = rewrite(t.Input, fn)
		}
	case *EagerOp:
		t.Input = rewrite(t.Input, fn)
	case *EmptyResultOp:
		t.Input = rewrite(t.Input, fn)
	case *ProductOp:
		t.Left = rewrite(t.Left, fn)
		t.Right = rewrite(t.Right, fn)
	}
	return fn(n)
}

// driveLabel picks the label a Scan drives from. The rest become a
// LabelFilter, because the label index is keyed on one label at a time.
func driveLabel(labels []uint16) uint16 {
	if len(labels) == 0 {
		return 0
	}
	return labels[0]
}

// nonDriveLabels reports the labels that still need checking after the
// variable was bound: all of them unless a Scan on this variable already
// drove one.
func nonDriveLabels(labels []uint16, boundBy Node) []uint16 {
	if len(labels) == 0 {
		return nil
	}
	if s, ok := boundBy.(*Scan); ok && s.Label == labels[0] {
		return labels[1:]
	}
	return labels
}

// components splits the pattern into connected components (relationships
// treated as undirected — connectivity, not reachability).
func components(p *Pattern) [][]int {
	parent := make([]int, len(p.Vars))
	for i := range parent {
		parent[i] = i
	}
	find := func(i int) int {
		for parent[i] != i {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	for _, e := range p.Edges {
		a, b := find(e.From), find(e.To)
		if a != b {
			parent[a] = b
		}
	}
	byRoot := map[int][]int{}
	var roots []int
	for i := range p.Vars {
		r := find(i)
		if _, seen := byRoot[r]; !seen {
			roots = append(roots, r)
		}
		byRoot[r] = append(byRoot[r], i)
	}
	sort.Ints(roots) // deterministic plans
	out := make([][]int, 0, len(roots))
	for _, r := range roots {
		out = append(out, byRoot[r])
	}
	return out
}

// legsInto returns, for target v, one leg per already-bound neighbour,
// with the direction oriented from the bound variable toward v.
func legsInto(v string, p *Pattern, bound map[string]bool) []IntersectLeg {
	var out []IntersectLeg
	for _, e := range p.Edges {
		from, to := p.Vars[e.From], p.Vars[e.To]
		switch {
		case to == v && bound[from]:
			out = append(out, IntersectLeg{Var: from, Types: e.Types, Dir: e.Dir, Rel: e.Var})
		case from == v && bound[to]:
			out = append(out, IntersectLeg{Var: to, Types: e.Types, Dir: flip(e.Dir), Rel: e.Var})
		}
	}
	return out
}

// conjuncts flattens an AND tree into its terms.
func conjuncts(e cypher.Expr) []cypher.Expr {
	if b, ok := e.(*cypher.Binary); ok && b.Op == "AND" {
		return append(conjuncts(b.L), conjuncts(b.R)...)
	}
	return []cypher.Expr{e}
}

// varsBound reports whether every variable referenced by e is bound.
func varsBound(e cypher.Expr, bound map[string]bool) bool {
	ok := true
	walkExpr(e, func(x cypher.Expr) {
		if v, isVar := x.(*cypher.Variable); isVar && !bound[v.Name] {
			ok = false
		}
	})
	return ok
}

// walkExpr visits every node of an expression tree.
func walkExpr(e cypher.Expr, fn func(cypher.Expr)) {
	if e == nil {
		return
	}
	fn(e)
	switch t := e.(type) {
	case *cypher.Binary:
		walkExpr(t.L, fn)
		walkExpr(t.R, fn)
	case *cypher.Comparison:
		walkExpr(t.L, fn)
		walkExpr(t.R, fn)
	case *cypher.StringExpr:
		walkExpr(t.L, fn)
		walkExpr(t.R, fn)
	case *cypher.Unary:
		walkExpr(t.X, fn)
	case *cypher.Property:
		walkExpr(t.Base, fn)
	case *cypher.LabelCheck:
		walkExpr(t.Base, fn)
	case *cypher.IsNull:
		walkExpr(t.X, fn)
	case *cypher.In:
		walkExpr(t.X, fn)
		walkExpr(t.List, fn)
	case *cypher.Index:
		walkExpr(t.Base, fn)
		walkExpr(t.I, fn)
	case *cypher.Slice:
		walkExpr(t.Base, fn)
		walkExpr(t.From, fn)
		walkExpr(t.To, fn)
	case *cypher.ListLit:
		for _, it := range t.Items {
			walkExpr(it, fn)
		}
	case *cypher.MapLit:
		for _, p := range t.Pairs {
			walkExpr(p.Val, fn)
		}
	case *cypher.FuncCall:
		for _, a := range t.Args {
			walkExpr(a, fn)
		}
	}
}

// errRelVar is the error for a relationship variable. It is its own
// function so the message stays identical wherever the limitation bites.
func errRelVar(name string) error {
	return fmt.Errorf("plan: relationship variable %q is not supported here: "+
		"it closes a cycle or joins two bound variables, which is planned as an "+
		"intersection of neighbour sets that carries no edge identity, so %q cannot be bound",
		name, name)
}

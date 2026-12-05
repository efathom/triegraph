package plan

import (
	"slices"

	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
	"triegraph/internal/exec"
)

// CollectMetaKeys is every vertex attribute the query reads.
//
// Query-wide, not per-operator, because the cache is query-wide: an entry
// warmed for a filter must still satisfy the projection above it, and it
// only does if both fetches asked for the same set. Collecting per-operator
// would leave the projection with a cache full of vertices missing exactly
// the column it wants.
//
// A name the catalog does not know contributes nothing. EvalExpr already
// answers Null for an unknown property and false for an unknown label, so
// there is no id to fetch — and no behaviour here to change.
func CollectMetaKeys(n Node, cat catalog.Catalog) exec.MetaKeys {
	props := map[uint16]struct{}{}
	labels := map[uint16]struct{}{}

	var visit func(Node)
	visit = func(x Node) {
		if x == nil {
			return
		}
		// LabelFilter carries ids directly: it is how `(b:Person)` in a
		// pattern is planned, and it is the node behind the row-dropping
		// bug this fixes.
		if lf, ok := x.(*LabelFilter); ok {
			for _, l := range lf.Labels {
				labels[l] = struct{}{}
			}
		}
		for _, e := range nodeExprs(x) {
			walkExpr(e, func(sub cypher.Expr) {
				switch t := sub.(type) {
				case *cypher.Property:
					if id, ok := cat.PropID(t.Prop); ok {
						props[id] = struct{}{}
					}
				case *cypher.LabelCheck:
					for _, name := range t.Labels {
						if id, ok := cat.LabelID(name); ok {
							labels[id] = struct{}{}
						}
					}
				}
			})
		}
		for _, c := range Children(x) {
			visit(c)
		}
	}
	visit(n)

	return exec.MetaKeys{Props: sortedIDs(props), Labels: sortedIDs(labels)}
}

// sortedIDs turns a set into a deduplicated ascending slice. The set
// travels in every metadata request, and an unstable order would make two
// identical queries send different bytes.
func sortedIDs(m map[uint16]struct{}) []uint16 {
	if len(m) == 0 {
		return nil
	}
	out := make([]uint16, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// nodeExprs returns the expressions one plan node evaluates.
func nodeExprs(n Node) []cypher.Expr {
	switch t := n.(type) {
	case *FilterOp:
		return []cypher.Expr{t.Pred}
	case *ProjectOp:
		out := make([]cypher.Expr, 0, len(t.Items))
		for _, it := range t.Items {
			out = append(out, it.Expr)
		}
		return out
	default:
		// Scan, ExpandOp, Intersect, RelUnique, ProductOp, AggregateOp,
		// SortOp, LimitOp and UnwindOp evaluate no vertex attributes.
		// AggregateOp and SortOp work on columns a ProjectOp beneath them
		// has already reduced, which is why they are here and not above.
		//
		// MergeOp and the other write operators are left out on purpose.
		// They are the WRITE path, and the distributed engine has no write
		// path yet (compileMerge refuses a partitioned env). If that
		// changes, a MERGE whose match reads a remote vertex would still
		// be CORRECT through the routed sources, just unbatched; the
		// failure mode of forgetting it here is slowness, not a wrong
		// answer.
		return nil
	}
}

// attrVars names the variables ONE operator reads attributes of — the set
// its prefetch has to warm. Sorted so the prefetch is deterministic.
func attrVars(n Node) []string {
	seen := map[string]struct{}{}
	if lf, ok := n.(*LabelFilter); ok {
		seen[lf.Var] = struct{}{}
	}
	for _, e := range nodeExprs(n) {
		walkExpr(e, func(sub cypher.Expr) {
			var base cypher.Expr
			switch t := sub.(type) {
			case *cypher.Property:
				base = t.Base
			case *cypher.LabelCheck:
				base = t.Base
			default:
				return
			}
			if v, ok := base.(*cypher.Variable); ok {
				seen[v.Name] = struct{}{}
			}
		})
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}

package plan

import (
	"fmt"

	"triegraph/internal/cypher"
	"triegraph/internal/exec"
)

// compileExpand lowers an ExpandOp, choosing the batched operator when the
// environment has a batch expander.
//
// The choice is this small on purpose. env.Cursors is enough for
// correctness on its own — an exec.RoutedCursorSource makes plain Expand
// span partitions — so this branch is a performance choice, not a
// correctness one, and deleting it leaves a working engine. That property
// is worth keeping: it means ExpandRemote can be turned off in one line if
// it is ever suspected.
func compileExpand(t *ExpandOp, in exec.Operator, env Env) exec.Operator {
	if env.Remote != nil {
		var e *exec.ExpandRemote
		switch t.Dir {
		case cypher.DirIn:
			e = exec.NewExpandRemoteIn(in, env.Remote, t.From, t.To)
		case cypher.DirBoth:
			e = exec.NewExpandRemoteBoth(in, env.Remote, t.From, t.To)
		default:
			e = exec.NewExpandRemote(in, env.Remote, t.From, t.To)
		}
		// The query's context, so a cancelled query stops asking. Without
		// it the requests ran under context.Background.
		if env.Ctx != nil {
			e = e.WithContext(env.Ctx)
		}
		return e
	}
	// The leg's type restriction travels with the operator: the cursor
	// source underneath carries the plan-wide union, so opening an untyped
	// cursor here scans every type the plan touches, not just this leg's.
	types := append([]uint16(nil), t.Types...)
	switch t.Dir {
	case cypher.DirIn:
		return exec.NewExpandInTyped(in, env.Cursors, t.From, t.To, types)
	case cypher.DirBoth:
		// An undirected relationship is the union of both adjacencies.
		// Treating it as an out-edge silently drops half the matches.
		return exec.NewExpandBothTyped(in, env.Cursors, t.From, t.To, types)
	default:
		return exec.NewExpandTyped(in, env.Cursors, t.From, t.To, types)
	}
}

// compileExpandEdges lowers an ExpandOp that binds its relationship. It
// reads edge rows from env.Edges (a cluster write transaction's) or the
// query's own transaction. A read-only cluster plan has neither -- the
// routed and batched sources yield neighbours, not edges -- and is refused
// by name.
func compileExpandEdges(t *ExpandOp, in exec.Operator, env Env) (exec.Operator, error) {
	src := env.Edges
	if src == nil && (env.Remote != nil || env.Scan != nil || env.Txn == nil) {
		in.Close()
		return nil, fmt.Errorf(
			"plan: relationship variable %q is not supported on a partitioned graph yet", t.Rel)
	}
	if src == nil {
		src = exec.NewKVEdgeSource(env.Txn, env.PID)
	}
	dir := exec.ExpandOut
	switch t.Dir {
	case cypher.DirIn:
		dir = exec.ExpandIn
	case cypher.DirBoth:
		dir = exec.ExpandBoth
	}
	return exec.NewExpandEdges(in, src, t.From, t.Rel, t.To, append([]uint16(nil), t.Types...), dir), nil
}

// withPrefetch wraps an operator's input so a block of rows has its vertex
// metadata warmed before that operator reads any of it.
//
// Per-operator, not once at the root: a prefetch above the whole plan is
// useless to a filter beneath it, and one below every operator would be
// redundant. Only LabelFilter, FilterOp and ProjectOp read attributes, so
// only they are wrapped — each over exactly the variables IT reads.
//
// A plan with a filter and a projection therefore makes two passes. The
// second is mostly cache hits: CollectMetaKeys is query-wide, so the first
// pass already fetched the columns the second one wants.
func withPrefetch(n Node, in exec.Operator, env Env) exec.Operator {
	if env.Prefetch == nil {
		return in
	}
	vars := attrVars(n)
	if len(vars) == 0 {
		return in
	}
	return exec.NewPropertyFetch(in, env.Prefetch, vars)
}

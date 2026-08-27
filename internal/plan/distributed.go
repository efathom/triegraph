package plan

import (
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
		switch t.Dir {
		case cypher.DirIn:
			return exec.NewExpandRemoteIn(in, env.Remote, t.From, t.To)
		case cypher.DirBoth:
			return exec.NewExpandRemoteBoth(in, env.Remote, t.From, t.To)
		default:
			return exec.NewExpandRemote(in, env.Remote, t.From, t.To)
		}
	}
	switch t.Dir {
	case cypher.DirIn:
		return exec.NewExpandIn(in, env.Cursors, t.From, t.To)
	case cypher.DirBoth:
		// An undirected relationship is the union of both adjacencies.
		// Treating it as an out-edge silently drops half the matches.
		return exec.NewExpandBoth(in, env.Cursors, t.From, t.To)
	default:
		return exec.NewExpand(in, env.Cursors, t.From, t.To)
	}
}

package plan

import (
	"context"
	"fmt"
	"math"
	"strings"

	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// Env carries everything Compile needs to bind a plan to storage.
type Env struct {
	Cursors exec.CursorSource
	// Remote, when set, makes ExpandOp compile to the batched operator
	// instead of the per-vertex one. nil means single-partition, which is
	// what every M1 caller passes.
	//
	// Note what this does NOT change: Intersect still compiles to LTJ over
	// env.Cursors. LTJ seeks its cursors to positions it computes from the
	// other legs' answers, so it cannot be batched ahead of time — it runs
	// over the routed source, one round trip per seek. Making that fast
	// needs a different idea (pushing the intersection to the owning
	// partition), and that is M3's.
	Remote exec.BatchExpander
	// Scan, when set, answers anchor scans across the whole cluster
	// instead of from env.PID alone. nil means single-partition.
	//
	// An anchor scan is the other half of making a query distributed, and
	// it is easy to forget: an expansion starts from a vertex the directory
	// can route, but a scan has no vertex to route by. Without this the
	// engine finds only the anchors that happen to live in the partition
	// the query was planned on, and returns a fraction of the answer with
	// no error.
	Scan exec.VertexScanner
	// Prefetch, when set, warms vertex metadata a block of rows at a time
	// beneath every operator that reads attributes. nil means
	// single-partition, where a metadata read is a local point get and
	// batching would only add latency.
	Prefetch exec.Prefetcher
	Props    exec.PropertySource
	Labels   exec.LabelSource
	Txn      *kv.Txn
	PID      uint32
	Params   map[string]any
	Cat      catalog.Catalog
	// Procedures runs a CALL. nil means this server has no procedure
	// support wired, and a CALL then fails at execution naming the
	// procedure — not a panic, and not an empty result, which would read as
	// "the graph has no vertices".
	Procedures exec.ProcedureRunner
	// Writer is the statement's transaction, for write clauses. nil means
	// a read-only execution, where a write clause fails to compile.
	Writer exec.TxWriter
	// Ensure registers the names write clauses introduce. Read clauses
	// keep resolving through Cat: an unknown label in a MATCH still
	// matches nothing rather than being created.
	Ensure exec.NameEnsurer
	// Ctx is the query's context, for operators that make their own
	// requests (the batched remote expansion). nil leaves them on
	// context.Background, which is what a single-partition query wants.
	Ctx context.Context
	// Vertices and Edges, when set, read every partition of a partitioned
	// graph through a write transaction's own view (a cluster write
	// transaction): anchor scans, labelled or not, external-id seeks and
	// MERGE's matching read Vertices, relationship variables and MERGE
	// Edges. nil reads Txn's partition, or Scan across the cluster.
	Vertices exec.VertexFinder
	Edges    exec.EdgeSource
}

// Compile lowers a logical plan to a runnable operator tree.
func Compile(n Node, env Env) (exec.Operator, error) {
	if n == nil {
		// A statement with no MATCH still needs a driving row — a leading
		// MERGE, or UNWIND over a literal list.
		return exec.NewSingleRow(), nil
	}
	switch t := n.(type) {
	case *Scan:
		if env.Vertices != nil {
			return inWriteTxn(env, func() (exec.Operator, error) {
				var vids []uint64
				err := env.Vertices.LabelVertices(t.Label, func(vid uint64) error {
					vids = append(vids, vid)
					return nil
				})
				return exec.NewVertexScan(t.Var, vids), err
			})
		}
		// Single-partition scans STREAM. env.Scan is the cluster-wide
		// scanner and still materialises — see scanVIDs — so this is the
		// path that a large label no longer allocates whole.
		if env.Scan == nil && env.Txn != nil {
			scan := func() (exec.Operator, error) {
				if t.Label == 0 {
					// No label: every vertex of the partition, from its stubs.
					return exec.NewLabelScan(t.Var, env.Txn.VertexCursor(env.PID)), nil
				}
				return exec.NewLabelScan(t.Var, env.Txn.LabelCursor(env.PID, t.Label)), nil
			}
			return inWriteTxn(env, scan)
		}
		vids, err := scanVIDs(t, env)
		if err != nil {
			return nil, err
		}
		return exec.NewVertexScan(t.Var, vids), nil

	case *ExtIDSeek:
		// The id is read here, at compile time for THIS execution, from
		// this execution's parameters -- not folded into the cached plan.
		v, err := EvalExpr(t.ExtID, nil, env)
		if err != nil {
			return nil, err
		}
		id, ok := v.AsInt()
		if !ok {
			// A non-integer cannot be an external id, so nothing matches.
			// That is a legitimate empty result, not an error: the scan
			// and filter this replaced would have returned the same.
			return exec.NewVertexScan(t.Var, nil), nil
		}
		if env.Vertices != nil {
			return inWriteTxn(env, func() (exec.Operator, error) {
				vid, found, err := env.Vertices.ExtIDVertex(t.Label, uint64(id))
				if err != nil || !found {
					return exec.NewVertexScan(t.Var, nil), err
				}
				return exec.NewVertexScan(t.Var, []uint64{vid}), nil
			})
		}
		if env.Txn == nil {
			return nil, fmt.Errorf("plan: seeking %q by external id needs a transaction", t.Var)
		}
		return inWriteTxn(env, func() (exec.Operator, error) {
			vid, found, err := env.Txn.LookupExtID(env.PID, t.Label, uint64(id))
			if err != nil {
				return nil, err
			}
			if !found {
				return exec.NewVertexScan(t.Var, nil), nil
			}
			return exec.NewVertexScan(t.Var, []uint64{vid}), nil
		})

	case *ExpandOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		if t.Rel != "" {
			return compileExpandEdges(t, in, env)
		}
		return compileExpand(t, in, env), nil

	case *Intersect:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		if len(t.Via) < 2 {
			return nil, fmt.Errorf("plan: Intersect needs at least 2 legs, got %d", len(t.Via))
		}
		legs := make([]exec.LTJLeg, len(t.Via))
		for i, v := range t.Via {
			legs[i] = exec.LTJLeg{Var: v.Var, Dir: ltjDir(v.Dir), Types: append([]uint16(nil), v.Types...)}
		}
		return exec.NewLTJBindN(in, env.Cursors, legs, t.Bind), nil

	case *LabelFilter:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		if env.Labels == nil {
			return nil, fmt.Errorf("plan: label check on %q needs a label source", t.Var)
		}
		in = withPrefetch(t, in, env)
		labels := append([]uint16(nil), t.Labels...)
		v := t.Var
		return exec.NewFilterErr(in, func(r exec.Row) (bool, error) {
			vid, ok := r[v].AsVID()
			if !ok {
				return false, nil
			}
			for _, l := range labels {
				has, err := env.Labels.HasLabel(vid, l)
				if err != nil || !has {
					return false, err
				}
			}
			return true, nil
		}), nil

	case *RelUnique:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		return compileRelUnique(in, t)

	case *ProductOp:
		l, err := Compile(t.Left, env)
		if err != nil {
			return nil, err
		}
		r, err := Compile(t.Right, env)
		if err != nil {
			l.Close()
			return nil, err
		}
		return exec.NewProduct(l, r), nil

	case *FilterOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		in = withPrefetch(t, in, env)
		return exec.NewFilterErr(in, func(r exec.Row) (bool, error) {
			v, err := EvalExpr(t.Pred, r, env)
			if err != nil {
				return false, err
			}
			b, ok := v.AsBool()
			return ok && b, nil
		}), nil

	case *ProjectOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		in = withPrefetch(t, in, env)
		if t.Keep != nil {
			// A prune, not a projection: the columns already exist.
			return exec.NewProduce(in, append([]string(nil), t.Keep...)), nil
		}
		cols := make([]string, len(t.Items))
		exprs := make([]cypher.Expr, len(t.Items))
		for i, it := range t.Items {
			cols[i], exprs[i] = it.Alias, it.Expr
		}
		return exec.NewProject(in, cols, func(r exec.Row) (exec.Row, error) {
			out := make(exec.Row, len(cols))
			for i, c := range cols {
				v, err := EvalExpr(exprs[i], r, env)
				if err != nil {
					return nil, err
				}
				out[c] = v
			}
			return out, nil
		}), nil

	case *AggregateOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		aggs := make([]exec.Agg, 0, len(t.Aggs))
		for _, a := range t.Aggs {
			f, err := aggFunc(a)
			if err != nil {
				in.Close()
				return nil, err
			}
			aggs = append(aggs, exec.Agg{Func: f, Var: a.Arg, Out: a.Out})
		}
		return exec.NewAggregate(in, append([]string(nil), t.GroupBy...), aggs), nil

	case *SortOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		keys := make([]string, len(t.Keys))
		desc := make([]bool, len(t.Keys))
		for i, k := range t.Keys {
			keys[i], desc[i] = k.Col, k.Desc
		}
		return exec.NewSort(in, keys, desc), nil

	case *LimitOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		take := uint64(math.MaxUint64)
		if t.Take >= 0 {
			take = uint64(t.Take)
		}
		skip := uint64(0)
		if t.Skip > 0 {
			skip = uint64(t.Skip)
		}
		return exec.NewLimit(in, skip, take), nil

	case *UnwindOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		// Only list literals and parameters have a list shape the compiler
		// can see. Anything else (a variable, a function call, ...) failed
		// at run time on the first row, after the query had already
		// "succeeded" — reject it here instead.
		switch t.Expr.(type) {
		case *cypher.ListLit, *cypher.Parameter:
		default:
			return nil, fmt.Errorf(
				"plan: UNWIND over %T is not supported yet; use a list literal or a list parameter", t.Expr)
		}
		return exec.NewUnwind(in, t.As, func(r exec.Row) ([]exec.Value, error) {
			return listValues(t.Expr, r, env)
		}), nil

	case *ProcedureCall:
		req, err := procedureRequest(t, env)
		if err != nil {
			return nil, err
		}
		aliases := make([]string, len(t.Yields))
		for i, y := range t.Yields {
			aliases[i] = y.Alias
		}
		return exec.NewProcedure(env.Procedures, req, aliases), nil

	case *CreateOp:
		return compileCreate(t, env)

	case *SetOp:
		return compileSet(t, env)

	case *RemoveOp:
		return compileRemove(t, env)

	case *DeleteOp:
		return compileDelete(t, env)

	case *EagerOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		return exec.NewEager(in), nil

	case *EmptyResultOp:
		in, err := Compile(t.Input, env)
		if err != nil {
			return nil, err
		}
		return exec.NewDrain(in), nil

	case *MergeOp:
		return compileMerge(t, env)

	default:
		return nil, fmt.Errorf("plan: cannot compile %T", n)
	}
}

// inWriteTxn builds an anchor operator. In a write transaction it is
// built lazily, on the statement's first pull, so it reads the
// transaction's buffer as it stands after the clauses before it have run
// (an Eager sits between a write and a later read; see beforeRead).
// Read-only executions build it now, as they always have.
func inWriteTxn(env Env, open func() (exec.Operator, error)) (exec.Operator, error) {
	if env.Writer != nil {
		return exec.NewLazy(open), nil
	}
	return open()
}

func ltjDir(d cypher.Direction) exec.LTJDir {
	switch d {
	case cypher.DirIn:
		return exec.LTJIn
	case cypher.DirBoth:
		return exec.LTJBoth
	default:
		return exec.LTJOut
	}
}

func aggFunc(a AggItem) (exec.AggFunc, error) {
	switch a.Func {
	case "count*":
		return exec.AggCount, nil
	case "count":
		if a.Distinct {
			return exec.AggCountDistinct, nil
		}
		return exec.AggCountVar, nil
	case "sum":
		return exec.AggSum, nil
	case "min":
		return exec.AggMin, nil
	case "max":
		return exec.AggMax, nil
	case "avg":
		return exec.AggAvg, nil
	}
	return 0, fmt.Errorf("plan: unsupported aggregate %q", a.Func)
}

// compileRelUnique builds the relationship-isomorphism check: two distinct
// pattern relationships may not bind the same graph edge.
//
// A cursor collapses parallel edges, so within one (src, etype, dst) the
// engine binds at most one edge — which makes that triple the edge's
// identity for this purpose. Two pattern relationships collide when their
// endpoints resolve to the same vertex pair (unordered if either is
// undirected) and their type sets overlap. Only those pairs are worth
// checking, so the work is decided once at compile time.
func compileRelUnique(in exec.Operator, t *RelUnique) (exec.Operator, error) {
	overlap := func(a, b []uint16) bool {
		// An empty type set means "any type", so it overlaps everything.
		if len(a) == 0 || len(b) == 0 {
			return true
		}
		for _, x := range a {
			for _, y := range b {
				if x == y {
					return true
				}
			}
		}
		return false
	}
	type pair struct {
		a, b      RelRef
		unordered bool
	}
	var checks []pair
	for i := 0; i < len(t.Rels); i++ {
		for j := i + 1; j < len(t.Rels); j++ {
			a, b := t.Rels[i], t.Rels[j]
			if !overlap(a.Types, b.Types) {
				continue
			}
			checks = append(checks, pair{a: a, b: b, unordered: a.Both || b.Both})
		}
	}
	if len(checks) == 0 {
		return in, nil
	}
	ends := func(r exec.Row, e RelRef, unordered bool) (uint64, uint64, bool) {
		f, fok := r[e.From].AsVID()
		to, tok := r[e.To].AsVID()
		if !fok || !tok {
			return 0, 0, false
		}
		if unordered && f > to {
			f, to = to, f
		}
		return f, to, true
	}
	return exec.NewFilterErr(in, func(r exec.Row) (bool, error) {
		for _, c := range checks {
			// Both relationships bound: they are distinct exactly when they
			// are different edges -- two parallel edges between one pair
			// are two relationships, which the endpoints cannot tell apart.
			if c.a.Var != "" && c.b.Var != "" {
				ea, aok := r[c.a.Var].AsEdge()
				eb, bok := r[c.b.Var].AsEdge()
				if aok && bok {
					if ea == eb {
						return false, nil
					}
					continue
				}
			}
			af, at, aok := ends(r, c.a, c.unordered)
			bf, bt, bok := ends(r, c.b, c.unordered)
			// A non-vertex endpoint is a planner bug, not a row to keep: the
			// uniqueness check cannot compare it, and passing the row through
			// would let two pattern relationships share one edge silently.
			if !aok {
				return false, fmt.Errorf(
					"plan: RelationshipUniqueness: endpoints %q,%q are not vertex bindings (%v, %v)",
					c.a.From, c.a.To, r[c.a.From], r[c.a.To])
			}
			if !bok {
				return false, fmt.Errorf(
					"plan: RelationshipUniqueness: endpoints %q,%q are not vertex bindings (%v, %v)",
					c.b.From, c.b.To, r[c.b.From], r[c.b.To])
			}
			if af == bf && at == bt {
				return false, nil // both pattern relationships are one edge
			}
		}
		return true, nil
	}), nil
}

// scanVIDs resolves a Scan to the vertex ids it binds, materialising them.
//
// The single-partition path no longer comes here — Compile builds an
// exec.LabelScan over a streaming kv.LabelCursor instead. What is left is
// the CLUSTER-WIDE scan (env.Scan), which fans out to every partition and
// concatenates the answers into one slice, so the coordinator still holds
// the whole label set and pays to serialise it over the network first.
//
// FOLLOW-UP, deliberately not done here: streaming that too. It needs a
// streaming ScanLabel RPC (the Expansion service's Expand is the pattern)
// and exec.VertexScanner's signature to change from
// ScanLabel(label) ([]uint64, error) to a cursor, plus a merge across
// partitions. The planner tempers the exposure by anchoring each component
// on its RAREST label (see rbo.go), so the shapes that reach a large label
// here are the ones with no smaller alternative.
func scanVIDs(s *Scan, env Env) ([]uint64, error) {
	if s.Label == 0 {
		return nil, fmt.Errorf(
			"plan: %q has no label and nothing to expand from; add a label so the scan has an index",
			s.Var)
	}
	if env.Scan != nil {
		return env.Scan.ScanLabel(s.Label)
	}
	return env.Txn.LabelVertices(env.PID, s.Label)
}

// listValues evaluates a list expression for UNWIND.
func listValues(e cypher.Expr, row exec.Row, env Env) ([]exec.Value, error) {
	switch t := e.(type) {
	case *cypher.ListLit:
		out := make([]exec.Value, 0, len(t.Items))
		for _, it := range t.Items {
			v, err := EvalExpr(it, row, env)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case *cypher.Parameter:
		raw, ok := env.Params[t.Name]
		if !ok {
			return nil, nil // an unset parameter unwinds to nothing
		}
		list, ok := raw.([]any)
		if !ok {
			return nil, fmt.Errorf("plan: UNWIND $%s: parameter is %T, want a list", t.Name, raw)
		}
		out := make([]exec.Value, 0, len(list))
		for _, x := range list {
			out = append(out, literalValue(x))
		}
		return out, nil
	default:
		return nil, fmt.Errorf(
			"plan: UNWIND over %T is not supported yet; use a list literal or a parameter", e)
	}
}

// EvalExpr evaluates a scalar expression against a row.
func EvalExpr(e cypher.Expr, row exec.Row, env Env) (exec.Value, error) {
	switch t := e.(type) {
	case *cypher.Literal:
		// Normalize lifts literals into generated parameters so one cached
		// plan can serve every query of the same shape. Reading t.Value here
		// would pin the plan to whichever literals it was built from.
		if t.Param != "" {
			if v, ok := env.Params[t.Param]; ok {
				return literalValue(v), nil
			}
		}
		return literalValue(t.Value), nil
	case *cypher.Variable:
		return row[t.Name], nil // absent reads as null
	case *cypher.Parameter:
		return literalValue(env.Params[t.Name]), nil
	case *cypher.Property:
		base, err := EvalExpr(t.Base, row, env)
		if err != nil {
			return exec.Null(), err
		}
		vid, isVertex := base.AsVID()
		edge, isEdge := base.AsEdge()
		if !isVertex && !isEdge {
			return exec.Null(), nil
		}
		pid, ok := env.Cat.PropID(t.Prop)
		if !ok {
			if err := catalogErr(env.Cat); err != nil {
				return exec.Null(), err // not "unknown": nobody could say
			}
			return exec.Null(), nil // unknown property is null, not an error
		}
		if isEdge {
			ep, ok := env.Props.(exec.EdgePropertySource)
			if !ok {
				return exec.Null(), fmt.Errorf(
					"plan: relationship properties are not readable here (%s.%s)", exprName(t.Base, 0), t.Prop)
			}
			return ep.EdgeProp(edge, pid)
		}
		return env.Props.Prop(vid, pid)
	case *cypher.LabelCheck:
		return evalLabelCheck(t, row, env)
	case *cypher.Comparison:
		l, err := EvalExpr(t.L, row, env)
		if err != nil {
			return exec.Null(), err
		}
		r, err := EvalExpr(t.R, row, env)
		if err != nil {
			return exec.Null(), err
		}
		if l.IsNull() || r.IsNull() {
			return exec.Null(), nil // three-valued logic
		}
		return exec.Bool(compareOp(t.Op, exec.Compare(l, r))), nil
	case *cypher.StringExpr:
		return evalStringExpr(t, row, env)
	case *cypher.In:
		return evalIn(t, row, env)
	case *cypher.Binary:
		return evalBinary(t, row, env)
	case *cypher.Unary:
		v, err := EvalExpr(t.X, row, env)
		if err != nil {
			return exec.Null(), err
		}
		switch t.Op {
		case "NOT":
			b, ok := v.AsBool()
			if !ok {
				return exec.Null(), nil
			}
			return exec.Bool(!b), nil
		case "-":
			if i, ok := v.AsInt(); ok {
				return exec.Int(-i), nil
			}
			if f, ok := v.AsFloat(); ok {
				return exec.Float(-f), nil
			}
			return exec.Null(), nil
		}
		return v, nil
	case *cypher.IsNull:
		v, err := EvalExpr(t.X, row, env)
		if err != nil {
			return exec.Null(), err
		}
		return exec.Bool(v.IsNull() != t.Not), nil
	case *cypher.ListLit:
		return exec.Null(), fmt.Errorf("plan: a list is not a scalar value here")
	case *cypher.CountAll, *cypher.FuncCall:
		return exec.Null(), fmt.Errorf(
			"plan: %s can only appear in a RETURN or WITH projection", exprName(e, 0))
	default:
		return exec.Null(), fmt.Errorf("plan: cannot evaluate %T", e)
	}
}

func evalLabelCheck(t *cypher.LabelCheck, row exec.Row, env Env) (exec.Value, error) {
	base, err := EvalExpr(t.Base, row, env)
	if err != nil {
		return exec.Null(), err
	}
	vid, ok := base.AsVID()
	if !ok {
		return exec.Null(), nil
	}
	if env.Labels == nil {
		return exec.Null(), fmt.Errorf("plan: label predicate needs a label source")
	}
	for _, name := range t.Labels {
		id, ok := env.Cat.LabelID(name)
		if !ok {
			if err := catalogErr(env.Cat); err != nil {
				return exec.Null(), err
			}
			return exec.Bool(false), nil // a label nothing carries
		}
		has, err := env.Labels.HasLabel(vid, id)
		if err != nil {
			return exec.Null(), err
		}
		if !has {
			return exec.Bool(false), nil
		}
	}
	return exec.Bool(true), nil
}

func evalStringExpr(t *cypher.StringExpr, row exec.Row, env Env) (exec.Value, error) {
	l, err := EvalExpr(t.L, row, env)
	if err != nil {
		return exec.Null(), err
	}
	r, err := EvalExpr(t.R, row, env)
	if err != nil {
		return exec.Null(), err
	}
	ls, lok := l.AsString()
	rs, rok := r.AsString()
	if !lok || !rok {
		return exec.Null(), nil
	}
	switch strings.ToUpper(t.Op) {
	case "STARTS WITH":
		return exec.Bool(strings.HasPrefix(ls, rs)), nil
	case "ENDS WITH":
		return exec.Bool(strings.HasSuffix(ls, rs)), nil
	case "CONTAINS":
		return exec.Bool(strings.Contains(ls, rs)), nil
	}
	return exec.Null(), fmt.Errorf("plan: unknown string operator %q", t.Op)
}

func evalIn(t *cypher.In, row exec.Row, env Env) (exec.Value, error) {
	x, err := EvalExpr(t.X, row, env)
	if err != nil {
		return exec.Null(), err
	}
	items, err := listValues(t.List, row, env)
	if err != nil {
		return exec.Null(), err
	}
	if x.IsNull() {
		return exec.Null(), nil
	}
	sawNull := false
	for _, it := range items {
		if it.IsNull() {
			sawNull = true
			continue
		}
		if exec.Compare(x, it) == 0 {
			return exec.Bool(true), nil
		}
	}
	if sawNull {
		return exec.Null(), nil // three-valued logic: might have matched
	}
	return exec.Bool(false), nil
}

func compareOp(op string, c int) bool {
	switch op {
	case "=":
		return c == 0
	case "<>":
		return c != 0
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	default:
		return c >= 0
	}
}

func evalBinary(t *cypher.Binary, row exec.Row, env Env) (exec.Value, error) {
	l, err := EvalExpr(t.L, row, env)
	if err != nil {
		return exec.Null(), err
	}
	switch t.Op {
	case "AND":
		if b, ok := l.AsBool(); ok && !b {
			return exec.Bool(false), nil // short-circuit
		}
	case "OR":
		if b, ok := l.AsBool(); ok && b {
			return exec.Bool(true), nil
		}
	}
	r, err := EvalExpr(t.R, row, env)
	if err != nil {
		return exec.Null(), err
	}
	lb, lok := l.AsBool()
	rb, rok := r.AsBool()
	switch t.Op {
	case "AND":
		if !lok || !rok {
			return exec.Null(), nil
		}
		return exec.Bool(lb && rb), nil
	case "OR":
		if !lok || !rok {
			return exec.Null(), nil
		}
		return exec.Bool(lb || rb), nil
	case "XOR":
		if !lok || !rok {
			return exec.Null(), nil
		}
		return exec.Bool(lb != rb), nil
	}
	return arith(t.Op, l, r)
}

// arith implements + - * / % ^ over Int and Float, plus string
// concatenation for `+`.
func arith(op string, l, r exec.Value) (exec.Value, error) {
	if l.IsNull() || r.IsNull() {
		return exec.Null(), nil
	}
	if op == "+" {
		if ls, ok := l.AsString(); ok {
			if rs, ok := r.AsString(); ok {
				return exec.Str(ls + rs), nil
			}
		}
	}
	li, lInt := l.AsInt()
	ri, rInt := r.AsInt()
	if lInt && rInt && op != "/" && op != "^" {
		switch op {
		case "+":
			return exec.Int(li + ri), nil
		case "-":
			return exec.Int(li - ri), nil
		case "*":
			return exec.Int(li * ri), nil
		case "%":
			if ri == 0 {
				return exec.Null(), nil
			}
			return exec.Int(li % ri), nil
		}
	}
	lf, lok := l.Number()
	rf, rok := r.Number()
	if !lok || !rok {
		return exec.Null(), nil
	}
	switch op {
	case "+":
		return exec.Float(lf + rf), nil
	case "-":
		return exec.Float(lf - rf), nil
	case "*":
		return exec.Float(lf * rf), nil
	case "/":
		if rf == 0 {
			return exec.Null(), nil
		}
		return exec.Float(lf / rf), nil
	case "%":
		if rf == 0 {
			return exec.Null(), nil
		}
		return exec.Float(math.Mod(lf, rf)), nil
	case "^":
		return exec.Float(math.Pow(lf, rf)), nil
	}
	return exec.Null(), fmt.Errorf("plan: unknown operator %q", op)
}

func literalValue(a any) exec.Value {
	switch t := a.(type) {
	case nil:
		return exec.Null()
	case int64:
		return exec.Int(t)
	case int:
		return exec.Int(int64(t))
	case float64:
		return exec.Float(t)
	case string:
		return exec.Str(t)
	case bool:
		return exec.Bool(t)
	default:
		return exec.Null()
	}
}

// catalogErr is the failure a catalog that remembers one (catalog.Reader)
// hit while resolving names. These lookups run per row, and a Catalog
// answers only found or not: without this a registry that could not be
// asked would read as "no such property" on every row -- null where there
// are values, false where there are labels -- and the query would succeed.
func catalogErr(c catalog.Catalog) error {
	if r, ok := c.(interface{ Err() error }); ok {
		return r.Err()
	}
	return nil
}

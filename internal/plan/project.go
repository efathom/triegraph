package plan

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"triegraph/internal/cypher"
)

// aggFuncs are the aggregate functions M1 plans. Anything else in a RETURN
// is a scalar function and is evaluated row-at-a-time.
var aggFuncs = map[string]bool{
	"count": true, "sum": true, "min": true, "max": true, "avg": true,
}

// isAgg reports whether e is itself an aggregate invocation.
func isAgg(e cypher.Expr) bool {
	switch t := e.(type) {
	case *cypher.CountAll:
		return true
	case *cypher.FuncCall:
		return aggFuncs[strings.ToLower(t.Name)]
	}
	return false
}

// hasAgg reports whether e contains an aggregate anywhere.
func hasAgg(e cypher.Expr) bool {
	found := false
	walkExpr(e, func(x cypher.Expr) {
		if isAgg(x) {
			found = true
		}
	})
	return found
}

// exprKey renders an expression to a canonical string. Two expressions with
// the same key are the same computation, which is how `ORDER BY a.name` is
// recognised as referring to the projected `a.name AS nm` rather than
// becoming a key the sort cannot see.
func exprKey(e cypher.Expr) string {
	var b strings.Builder
	writeExprKey(&b, e)
	return b.String()
}

func writeExprKey(b *strings.Builder, e cypher.Expr) {
	if e == nil {
		b.WriteString("<nil>")
		return
	}
	tok := func(prefix, s string) {
		b.WriteString(prefix)
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
	}
	switch t := e.(type) {
	case *cypher.Literal:
		// A normalized literal keys on its parameter name, so two queries
		// differing only in literals produce the same expression keys and
		// therefore the same plan shape.
		if t.Param != "" {
			tok("lit", t.Param)
			return
		}
		fmt.Fprintf(b, "lit(%T:%v)", t.Value, t.Value)
	case *cypher.Parameter:
		tok("par", t.Name)
	case *cypher.Variable:
		tok("var", t.Name)
	case *cypher.Star:
		b.WriteString("star")
	case *cypher.CountAll:
		b.WriteString("count(*)")
	case *cypher.Property:
		b.WriteString("prop(")
		writeExprKey(b, t.Base)
		tok(",", t.Prop)
		b.WriteByte(')')
	case *cypher.Unary:
		tok("un", t.Op)
		b.WriteByte('(')
		writeExprKey(b, t.X)
		b.WriteByte(')')
	case *cypher.Binary:
		tok("bin", t.Op)
		b.WriteByte('(')
		writeExprKey(b, t.L)
		b.WriteByte(',')
		writeExprKey(b, t.R)
		b.WriteByte(')')
	case *cypher.Comparison:
		tok("cmp", t.Op)
		b.WriteByte('(')
		writeExprKey(b, t.L)
		b.WriteByte(',')
		writeExprKey(b, t.R)
		b.WriteByte(')')
	case *cypher.StringExpr:
		tok("str", t.Op)
		b.WriteByte('(')
		writeExprKey(b, t.L)
		b.WriteByte(',')
		writeExprKey(b, t.R)
		b.WriteByte(')')
	case *cypher.IsNull:
		fmt.Fprintf(b, "isnull(%v,", t.Not)
		writeExprKey(b, t.X)
		b.WriteByte(')')
	case *cypher.In:
		b.WriteString("in(")
		writeExprKey(b, t.X)
		b.WriteByte(',')
		writeExprKey(b, t.List)
		b.WriteByte(')')
	case *cypher.LabelCheck:
		b.WriteString("label(")
		writeExprKey(b, t.Base)
		for _, l := range t.Labels {
			tok(",", l)
		}
		b.WriteByte(')')
	case *cypher.Index:
		b.WriteString("idx(")
		writeExprKey(b, t.Base)
		b.WriteByte(',')
		writeExprKey(b, t.I)
		b.WriteByte(')')
	case *cypher.Slice:
		b.WriteString("slice(")
		writeExprKey(b, t.Base)
		b.WriteByte(',')
		writeExprKey(b, t.From)
		b.WriteByte(',')
		writeExprKey(b, t.To)
		b.WriteByte(')')
	case *cypher.ListLit:
		b.WriteString("list(")
		for _, it := range t.Items {
			writeExprKey(b, it)
			b.WriteByte(',')
		}
		b.WriteByte(')')
	case *cypher.MapLit:
		b.WriteString("map(")
		keys := make([]string, 0, len(t.Pairs))
		vals := map[string]cypher.Expr{}
		for _, pr := range t.Pairs {
			keys = append(keys, pr.Key)
			vals[pr.Key] = pr.Val
		}
		sort.Strings(keys)
		for _, k := range keys {
			tok("", k)
			b.WriteByte('=')
			writeExprKey(b, vals[k])
			b.WriteByte(',')
		}
		b.WriteByte(')')
	case *cypher.FuncCall:
		tok("fn", strings.ToLower(t.Name))
		fmt.Fprintf(b, "[d=%v](", t.Distinct)
		for _, a := range t.Args {
			writeExprKey(b, a)
			b.WriteByte(',')
		}
		b.WriteByte(')')
	default:
		fmt.Fprintf(b, "<%T>", e)
	}
}

// rewriteExpr rebuilds e, giving fn the chance to replace any subtree. fn
// returning a non-nil expression stops the descent at that node.
func rewriteExpr(e cypher.Expr, fn func(cypher.Expr) cypher.Expr) cypher.Expr {
	if e == nil {
		return nil
	}
	if r := fn(e); r != nil {
		return r
	}
	rw := func(x cypher.Expr) cypher.Expr { return rewriteExpr(x, fn) }
	switch t := e.(type) {
	case *cypher.Unary:
		return &cypher.Unary{Op: t.Op, X: rw(t.X)}
	case *cypher.Binary:
		return &cypher.Binary{Op: t.Op, L: rw(t.L), R: rw(t.R)}
	case *cypher.Comparison:
		return &cypher.Comparison{Op: t.Op, L: rw(t.L), R: rw(t.R)}
	case *cypher.StringExpr:
		return &cypher.StringExpr{Op: t.Op, L: rw(t.L), R: rw(t.R)}
	case *cypher.Property:
		return &cypher.Property{Base: rw(t.Base), Prop: t.Prop}
	case *cypher.IsNull:
		return &cypher.IsNull{Not: t.Not, X: rw(t.X)}
	case *cypher.In:
		return &cypher.In{X: rw(t.X), List: rw(t.List)}
	case *cypher.LabelCheck:
		return &cypher.LabelCheck{Base: rw(t.Base), Labels: t.Labels}
	case *cypher.Index:
		return &cypher.Index{Base: rw(t.Base), I: rw(t.I)}
	case *cypher.Slice:
		return &cypher.Slice{Base: rw(t.Base), From: rw(t.From), To: rw(t.To)}
	case *cypher.ListLit:
		items := make([]cypher.Expr, len(t.Items))
		for i, it := range t.Items {
			items[i] = rw(it)
		}
		return &cypher.ListLit{Items: items}
	case *cypher.FuncCall:
		args := make([]cypher.Expr, len(t.Args))
		for i, a := range t.Args {
			args[i] = rw(a)
		}
		return &cypher.FuncCall{Name: t.Name, Distinct: t.Distinct, Args: args}
	default:
		return e
	}
}

// exprName derives the output column name Cypher gives an unaliased item.
func exprName(e cypher.Expr, i int) string {
	switch t := e.(type) {
	case *cypher.Variable:
		return t.Name
	case *cypher.Property:
		if base, ok := t.Base.(*cypher.Variable); ok {
			return base.Name + "." + t.Prop
		}
	case *cypher.CountAll:
		return "count(*)"
	case *cypher.FuncCall:
		return strings.ToLower(t.Name) + "(...)"
	case *cypher.Star:
		return "*"
	}
	return fmt.Sprintf("col%d", i)
}

// projection builds RETURN / WITH: projection, aggregation, DISTINCT,
// ORDER BY, SKIP and LIMIT, in Cypher's evaluation order.
//
// The shape when aggregates are present is the standard three stages:
//
//	Project  — every grouping key and aggregate argument down to a column
//	Aggregate — group and fold
//	Project  — the user's items, with aggregates replaced by their columns
//
// Sort keys are resolved to columns, adding a hidden one when the ORDER BY
// expression was not returned. Sort runs above the projection, so an
// unresolved key would silently be an absent column and the sort a no-op.
func (b *builder) projection(in Node, items []cypher.ReturnItem, distinct bool,
	order []cypher.SortItem, skip, lim *int64, where cypher.Expr) (Node, error) {

	items, err := b.expandStar(items)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("plan: projection has no items")
	}

	aliases := make([]string, len(items))
	for i, it := range items {
		aliases[i] = it.Alias
		if aliases[i] == "" {
			aliases[i] = exprName(it.Expr, i)
		}
	}

	var cur Node
	if anyAgg(items) {
		cur, err = b.aggregated(in, items, aliases, order)
	} else {
		cur, err = b.scalar(in, items, aliases, order, distinct)
	}
	if err != nil {
		return nil, err
	}

	// WITH ... WHERE filters the projected row, so it sits above the
	// projection and refers to the aliases.
	if where != nil {
		cur = &FilterOp{Input: cur, Pred: where}
	}
	if distinct && anyAgg(items) {
		cur = &AggregateOp{Input: cur, GroupBy: append([]string(nil), aliases...)}
	}
	if len(order) > 0 {
		s := &SortOp{Input: cur}
		for _, o := range order {
			s.Keys = append(s.Keys, SortKey{
				Col: b.sortColumn(o.Expr, items, aliases), Desc: o.Desc})
		}
		cur = s
	}
	if skip != nil || lim != nil {
		if b.wrote {
			// A LIMIT drops rows, never the writes that made them.
			cur = b.eager(cur)
		}
		l := &LimitOp{Input: cur, Take: -1}
		if skip != nil {
			l.Skip = *skip
		}
		if lim != nil {
			l.Take = *lim
		}
		cur = l
	}
	// Drop any hidden ORDER BY column so the client sees only what it asked
	// for. Keep is a prune, not a re-projection: nothing is re-evaluated.
	if cols := Columns(cur); len(cols) != len(aliases) {
		cur = &ProjectOp{Input: cur, Keep: append([]string(nil), aliases...)}
	}

	b.rebind(aliases)
	return cur, nil
}

// rebind replaces the bound-variable set with the projected aliases: after
// a WITH, only what was projected is in scope.
func (b *builder) rebind(aliases []string) {
	b.bound = make(map[string]bool, len(aliases))
	b.rels = map[string]bool{}
	for _, a := range aliases {
		b.bound[a] = true
	}
}

func anyAgg(items []cypher.ReturnItem) bool {
	for _, it := range items {
		if hasAgg(it.Expr) {
			return true
		}
	}
	return false
}

// expandStar replaces `RETURN *` with one item per bound variable.
func (b *builder) expandStar(items []cypher.ReturnItem) ([]cypher.ReturnItem, error) {
	out := make([]cypher.ReturnItem, 0, len(items))
	for _, it := range items {
		if _, star := it.Expr.(*cypher.Star); !star {
			out = append(out, it)
			continue
		}
		names := make([]string, 0, len(b.bound))
		for v := range b.bound {
			if !strings.HasPrefix(v, "$anon") && !strings.HasPrefix(v, " ") {
				names = append(names, v)
			}
		}
		if len(names) == 0 {
			return nil, fmt.Errorf("plan: RETURN * with no variables in scope")
		}
		sort.Strings(names)
		for _, n := range names {
			out = append(out, cypher.ReturnItem{Expr: &cypher.Variable{Name: n}, Alias: n})
		}
	}
	return out, nil
}

// scalar is the no-aggregate projection.
func (b *builder) scalar(in Node, items []cypher.ReturnItem, aliases []string,
	order []cypher.SortItem, distinct bool) (Node, error) {
	proj := &ProjectOp{Input: in}
	for i, it := range items {
		proj.Items = append(proj.Items, ProjectItem{Expr: it.Expr, Alias: aliases[i]})
	}
	// An ORDER BY expression that was not returned still has to be
	// computed, so project it under a hidden name.
	hidden := map[string]bool{}
	for _, o := range order {
		if b.resolveKnown(o.Expr, items, aliases) != "" {
			continue
		}
		if distinct {
			return nil, fmt.Errorf(
				"plan: ORDER BY with DISTINCT must name a returned column")
		}
		name := b.hiddenFor(o.Expr)
		if hidden[name] {
			continue
		}
		hidden[name] = true
		proj.Items = append(proj.Items, ProjectItem{Expr: o.Expr, Alias: name})
	}
	var cur Node = proj
	if distinct {
		cur = &AggregateOp{Input: cur, GroupBy: append([]string(nil), aliases...)}
	}
	return cur, nil
}

// hidden names are derived from the expression key so the same ORDER BY
// expression resolves to the same column every time.
func (b *builder) hiddenFor(e cypher.Expr) string { return " ord:" + exprKey(e) }

// resolveKnown returns the alias an ORDER BY expression already refers to,
// or "" when it needs a hidden column. It matches on the alias name first
// (`ORDER BY nm`), then on the projected expression (`ORDER BY a.name`
// against `RETURN a.name AS nm`).
func (b *builder) resolveKnown(e cypher.Expr, items []cypher.ReturnItem, aliases []string) string {
	if v, ok := e.(*cypher.Variable); ok {
		for _, a := range aliases {
			if a == v.Name {
				return a
			}
		}
	}
	k := exprKey(e)
	for i, it := range items {
		if exprKey(it.Expr) == k {
			return aliases[i]
		}
	}
	return ""
}

// sortColumn names the projected column an ORDER BY expression sorts on.
func (b *builder) sortColumn(e cypher.Expr, items []cypher.ReturnItem, aliases []string) string {
	if a := b.resolveKnown(e, items, aliases); a != "" {
		return a
	}
	return b.hiddenFor(e)
}

// aggregated builds the three-stage aggregation.
func (b *builder) aggregated(in Node, items []cypher.ReturnItem, aliases []string,
	order []cypher.SortItem) (Node, error) {

	pre := &ProjectOp{Input: in}
	agg := &AggregateOp{}

	groupCol := map[string]string{} // expr key -> pre-projection column
	aggCol := map[string]string{}   // expr key -> aggregate output column

	addGroup := func(e cypher.Expr) string {
		k := exprKey(e)
		if c, ok := groupCol[k]; ok {
			return c
		}
		c := b.col("g")
		groupCol[k] = c
		pre.Items = append(pre.Items, ProjectItem{Expr: e, Alias: c})
		agg.GroupBy = append(agg.GroupBy, c)
		return c
	}

	addAgg := func(e cypher.Expr) (string, error) {
		k := exprKey(e)
		if c, ok := aggCol[k]; ok {
			return c, nil
		}
		item := AggItem{Out: b.col("a")}
		switch t := e.(type) {
		case *cypher.CountAll:
			item.Func = "count*"
		case *cypher.FuncCall:
			if len(t.Args) != 1 {
				return "", fmt.Errorf("plan: %s() takes exactly one argument", t.Name)
			}
			item.Func = strings.ToLower(t.Name)
			item.Distinct = t.Distinct
			arg := b.col("x")
			pre.Items = append(pre.Items, ProjectItem{Expr: t.Args[0], Alias: arg})
			item.Arg = arg
		default:
			return "", fmt.Errorf("plan: %T is not an aggregate", e)
		}
		aggCol[k] = item.Out
		agg.Aggs = append(agg.Aggs, item)
		return item.Out, nil
	}

	// Every non-aggregate item is a grouping key. Register them all before
	// rewriting so a bare `a.name` inside an aggregate expression resolves.
	for _, it := range items {
		if !hasAgg(it.Expr) {
			addGroup(it.Expr)
		}
	}
	for _, o := range order {
		if !hasAgg(o.Expr) && b.resolveKnown(o.Expr, items, aliases) == "" {
			addGroup(o.Expr)
		}
	}

	var aggErr error
	subst := func(e cypher.Expr) cypher.Expr {
		if aggErr != nil {
			return &cypher.Literal{}
		}
		if isAgg(e) {
			c, err := addAgg(e)
			if err != nil {
				aggErr = err
				return &cypher.Literal{}
			}
			return &cypher.Variable{Name: c}
		}
		if c, ok := groupCol[exprKey(e)]; ok {
			return &cypher.Variable{Name: c}
		}
		return nil
	}

	post := &ProjectOp{}
	for i, it := range items {
		post.Items = append(post.Items, ProjectItem{
			Expr: rewriteExpr(it.Expr, subst), Alias: aliases[i]})
	}
	// An ORDER BY over an aggregate that was not returned needs its own
	// hidden column, computed by the same Aggregate.
	for _, o := range order {
		if b.resolveKnown(o.Expr, items, aliases) != "" {
			continue
		}
		post.Items = append(post.Items, ProjectItem{
			Expr: rewriteExpr(o.Expr, subst), Alias: b.hiddenFor(o.Expr)})
	}
	if aggErr != nil {
		return nil, aggErr
	}
	if len(pre.Items) == 0 {
		// A global aggregate with no arguments — `RETURN count(*)` — still
		// needs a driving projection so Aggregate has an input row per
		// match.
		pre.Items = append(pre.Items, ProjectItem{Expr: &cypher.Literal{}, Alias: b.col("g")})
		agg.GroupBy = nil
	}
	agg.Input = pre
	post.Input = agg
	return post, nil
}

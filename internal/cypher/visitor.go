package cypher

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/antlr4-go/antlr/v4"

	"triegraph/internal/cypher/parser"
)

// astBuilder lowers the openCypher parse tree to the Triegraph AST.
// It embeds the generated base visitor (no-op defaults) and overrides the
// M1-surface rules. The first error (syntax is already handled by the
// errorCollector; here: unsupported features) is recorded in b.err.
type astBuilder struct {
	*parser.BaseCypherParserVisitor
	err *Error
}

func (b *astBuilder) fail(ctx antlr.ParserRuleContext, what string) {
	if b.err == nil {
		b.err = unsupported(ctx, what)
	}
}

// ---------------------------------------------------------------------------
// queries / statements

func (b *astBuilder) VisitScript(ctx *parser.ScriptContext) interface{} {
	return ctx.Query().Accept(b)
}

func (b *astBuilder) VisitQuery(ctx *parser.QueryContext) interface{} {
	if ctx.RegularQuery() != nil {
		return ctx.RegularQuery().Accept(b)
	}
	if sc := ctx.StandaloneCall(); sc != nil {
		c := b.standaloneCall(sc)
		if b.err != nil {
			return nil
		}
		return &Statement{Clauses: []Clause{c}}
	}
	b.fail(ctx, "unsupported query form")
	return nil
}

// standaloneCall lowers a CALL that is the whole statement.
//
// YIELD * is refused rather than expanded. Expanding it here would bind the
// procedure's columns as they are TODAY, so a procedure that later yields one
// more column would silently widen an existing query's result — the same
// reason YIELD is required at all.
func (b *astBuilder) standaloneCall(ctx parser.IStandaloneCallContext) *Call {
	if ctx.MULT() != nil {
		b.fail(ctx, "CALL ... YIELD * is not supported; name the columns you want")
		return nil
	}
	return b.callClause(ctx, ctx.InvocationName(), ctx.ParenExpressionChain(),
		ctx.YIELD() != nil, ctx.YieldItems())
}

// callClause is the shared body of both CALL forms: they differ only in
// whether YIELD * is spellable.
func (b *astBuilder) callClause(ctx antlr.ParserRuleContext, name parser.IInvocationNameContext,
	args parser.IParenExpressionChainContext, hasYield bool, items parser.IYieldItemsContext) *Call {

	c := &Call{Name: b.invocationName(name)}
	if args != nil {
		if ec := args.ExpressionChain(); ec != nil {
			for _, e := range ec.AllExpression() {
				c.Args = append(c.Args, b.expr(e))
			}
		}
	}
	if !hasYield || items == nil {
		b.fail(ctx, fmt.Sprintf("CALL %s requires YIELD naming the columns to return", c.Name))
		return nil
	}
	if items.Where() != nil {
		// A WHERE inside YIELD would filter before the columns are bound
		// downstream. Refusing it costs the caller a following WHERE clause
		// and avoids a second, subtly different filter position.
		b.fail(ctx, "WHERE inside YIELD is not supported; use a following WHERE clause")
		return nil
	}
	for _, it := range items.AllYieldItem() {
		syms := it.AllSymbol()
		if len(syms) == 0 {
			b.fail(ctx, "YIELD item has no column name")
			return nil
		}
		y := YieldItem{Name: b.symbol(syms[0])}
		// Alias is never left empty, so nothing downstream has to decide
		// which of the two names a row is keyed by.
		y.Alias = y.Name
		if it.AS() != nil && len(syms) > 1 {
			y.Alias = b.symbol(syms[1])
		}
		c.Yields = append(c.Yields, y)
	}
	if len(c.Yields) == 0 {
		b.fail(ctx, fmt.Sprintf("CALL %s requires YIELD naming the columns to return", c.Name))
		return nil
	}
	return c
}

func (b *astBuilder) VisitRegularQuery(ctx *parser.RegularQueryContext) interface{} {
	st := ctx.SingleQuery().Accept(b)
	if b.err != nil {
		return nil
	}
	s := st.(*Statement)
	for _, u := range ctx.AllUnionSt() {
		uq := u.Accept(b)
		if b.err != nil {
			return nil
		}
		s.Unions = append(s.Unions, *uq.(*Union))
	}
	return s
}

func (b *astBuilder) VisitSingleQuery(ctx *parser.SingleQueryContext) interface{} {
	if ctx.SinglePartQ() != nil {
		return ctx.SinglePartQ().Accept(b)
	}
	return ctx.MultiPartQ().Accept(b)
}

func (b *astBuilder) VisitSinglePartQ(ctx *parser.SinglePartQContext) interface{} {
	var clauses []Clause
	for _, r := range ctx.AllReadingStatement() {
		clauses = append(clauses, b.readingStmt(r))
		if b.err != nil {
			return nil
		}
	}
	for _, u := range ctx.AllUpdatingStatement() {
		clauses = append(clauses, b.updatingStmt(u))
		if b.err != nil {
			return nil
		}
	}
	if ctx.ReturnSt() != nil {
		ret := ctx.ReturnSt().Accept(b)
		if b.err != nil {
			return nil
		}
		clauses = append(clauses, ret.(Clause))
	}
	return &Statement{Clauses: clauses}
}

func (b *astBuilder) VisitMultiPartQ(ctx *parser.MultiPartQContext) interface{} {
	var clauses []Clause
	for _, child := range ctx.GetChildren() {
		switch c := child.(type) {
		case parser.IReadingStatementContext:
			clauses = append(clauses, b.readingStmt(c))
		case parser.IUpdatingStatementContext:
			clauses = append(clauses, b.updatingStmt(c))
		case parser.IWithStContext:
			w := b.VisitWithSt(c.(*parser.WithStContext))
			if b.err != nil {
				return nil
			}
			clauses = append(clauses, w.(Clause))
		case parser.ISinglePartQContext:
			sp := b.VisitSinglePartQ(c.(*parser.SinglePartQContext))
			if b.err != nil {
				return nil
			}
			clauses = append(clauses, sp.(*Statement).Clauses...)
		}
		if b.err != nil {
			return nil
		}
	}
	return &Statement{Clauses: clauses}
}

func (b *astBuilder) VisitUnionSt(ctx *parser.UnionStContext) interface{} {
	sp := ctx.SingleQuery().Accept(b)
	if b.err != nil {
		return nil
	}
	return &Union{All: ctx.ALL() != nil, Clauses: sp.(*Statement).Clauses}
}

func (b *astBuilder) readingStmt(ctx parser.IReadingStatementContext) Clause {
	c := ctx.(*parser.ReadingStatementContext)
	var out interface{}
	switch {
	case c.MatchSt() != nil:
		out = c.MatchSt().Accept(b)
	case c.UnwindSt() != nil:
		out = c.UnwindSt().Accept(b)
	case c.QueryCallSt() != nil:
		qc := c.QueryCallSt().(*parser.QueryCallStContext)
		call := b.callClause(qc, qc.InvocationName(), qc.ParenExpressionChain(),
			qc.YIELD() != nil, qc.YieldItems())
		if b.err != nil {
			return nil
		}
		return call
	default:
		b.fail(c, "unsupported reading clause")
		return nil
	}
	if b.err != nil {
		return nil
	}
	return out.(Clause)
}

func (b *astBuilder) updatingStmt(ctx parser.IUpdatingStatementContext) Clause {
	c := ctx.(*parser.UpdatingStatementContext)
	var out interface{}
	switch {
	case c.CreateSt() != nil:
		out = c.CreateSt().Accept(b)
	case c.MergeSt() != nil:
		out = c.MergeSt().Accept(b)
	case c.DeleteSt() != nil:
		out = c.DeleteSt().Accept(b)
	case c.SetSt() != nil:
		out = c.SetSt().Accept(b)
	default:
		out = c.RemoveSt().Accept(b)
	}
	if b.err != nil {
		return nil
	}
	return out.(Clause)
}

func (b *astBuilder) VisitMatchSt(ctx *parser.MatchStContext) interface{} {
	pw := ctx.PatternWhere()
	m := &Match{Optional: ctx.OPTIONAL() != nil}
	p := b.pattern(pw.Pattern())
	if b.err != nil {
		return nil
	}
	m.Patterns = []Pattern{p}
	if pw.Where() != nil {
		m.Where = b.expr(pw.Where().Expression())
	}
	return m
}

func (b *astBuilder) VisitUnwindSt(ctx *parser.UnwindStContext) interface{} {
	return &Unwind{Expr: b.expr(ctx.Expression()), As: b.symbol(ctx.Symbol())}
}

func (b *astBuilder) VisitCreateSt(ctx *parser.CreateStContext) interface{} {
	c := &Create{}
	p := b.pattern(ctx.Pattern())
	if b.err != nil {
		return nil
	}
	c.Patterns = []Pattern{p}
	return c
}

func (b *astBuilder) VisitMergeSt(ctx *parser.MergeStContext) interface{} {
	part := b.patternPart(ctx.PatternPart())
	if b.err != nil {
		return nil
	}
	// v1 MERGE is single-vertex only (MergeNode operator, M1-4); rel and
	// multi-node patterns have no execution path yet.
	if len(part.Nodes) != 1 || len(part.Rels) != 0 {
		b.fail(ctx, "MERGE on relationship/multi-node patterns is not in the M1 surface (v1)")
		return nil
	}
	m := &Merge{Part: part}
	for _, a := range ctx.AllMergeAction() {
		if a.MATCH() != nil {
			m.OnMatch = append(m.OnMatch, b.setItems(a.SetSt())...)
		} else {
			m.OnCreate = append(m.OnCreate, b.setItems(a.SetSt())...)
		}
		if b.err != nil {
			return nil
		}
	}
	return m
}

func (b *astBuilder) VisitDeleteSt(ctx *parser.DeleteStContext) interface{} {
	d := &Delete{Detach: ctx.DETACH() != nil}
	if ec := ctx.ExpressionChain(); ec != nil {
		for _, e := range ec.AllExpression() {
			d.Exprs = append(d.Exprs, b.expr(e))
		}
	}
	return d
}

func (b *astBuilder) VisitSetSt(ctx *parser.SetStContext) interface{} {
	return &Set{Items: b.setItems(ctx)}
}

func (b *astBuilder) setItems(ctx parser.ISetStContext) []SetItem {
	var items []SetItem
	for _, si := range ctx.AllSetItem() {
		items = append(items, b.setItem(si))
	}
	return items
}

func (b *astBuilder) setItem(ctx parser.ISetItemContext) SetItem {
	if ctx.NodeLabels() != nil {
		return SetItem{
			Kind:   SetLabels,
			Var:    b.symbol(ctx.Symbol()),
			Labels: b.labels(ctx.NodeLabels()),
		}
	}
	if pe := ctx.PropertyExpression(); pe != nil {
		// `setItem` alternative 1 (propertyExpression ASSIGN expression)
		// also matches a bare `x = expr`, because propertyExpression is
		// `atom (DOT name)*` and ANTLR resolves to the first alternative
		// that matches. Discriminate on the lowered node, not the rule.
		switch t := b.expr(pe).(type) {
		case *Property:
			return SetItem{Kind: SetProp, Prop: t, Value: b.expr(ctx.Expression())}
		case *Variable:
			return SetItem{Kind: SetVar, Var: t.Name, Value: b.expr(ctx.Expression())}
		default:
			if b.err == nil {
				b.fail(pe, "SET target must be a variable or a property reference")
			}
			return SetItem{}
		}
	}
	return SetItem{
		Kind:  SetVar,
		Var:   b.symbol(ctx.Symbol()),
		Add:   ctx.ADD_ASSIGN() != nil,
		Value: b.expr(ctx.Expression()),
	}
}

func (b *astBuilder) VisitRemoveSt(ctx *parser.RemoveStContext) interface{} {
	r := &Remove{}
	for _, ri := range ctx.AllRemoveItem() {
		if pe := ri.PropertyExpression(); pe != nil {
			prop, ok := b.expr(pe).(*Property)
			if !ok {
				b.fail(pe, "REMOVE target must be a property reference or a label")
				return nil
			}
			r.Items = append(r.Items, RemoveItem{Kind: RemoveProp, Prop: prop})
		} else {
			r.Items = append(r.Items, RemoveItem{Kind: RemoveLabel, Var: b.symbol(ri.Symbol()), Labels: b.labels(ri.NodeLabels())})
		}
	}
	return r
}

func (b *astBuilder) VisitReturnSt(ctx *parser.ReturnStContext) interface{} {
	return b.projection(ctx.ProjectionBody(), nil, false)
}

func (b *astBuilder) VisitWithSt(ctx *parser.WithStContext) interface{} {
	var w Expr
	if ctx.Where() != nil {
		w = b.expr(ctx.Where().Expression())
	}
	return b.projection(ctx.ProjectionBody(), w, true)
}

// projection builds Return or With from a projectionBody (RETURN/WITH
// share the body; only WITH may carry WHERE).
func (b *astBuilder) projection(pb parser.IProjectionBodyContext, w Expr, isWith bool) interface{} {
	ret := Return{
		Distinct: pb.DISTINCT() != nil,
		OrderBy:  b.orderItems(pb.OrderSt()),
	}
	if pb.SkipSt() != nil {
		v := b.intLimit(pb.SkipSt().Expression())
		if b.err != nil {
			return nil
		}
		ret.Skip = &v
	}
	if pb.LimitSt() != nil {
		v := b.intLimit(pb.LimitSt().Expression())
		if b.err != nil {
			return nil
		}
		ret.Lim = &v
	}
	// projectionItems: `*` or expression (AS symbol)?
	if pi := pb.ProjectionItems(); pi.MULT() != nil {
		ret.Items = append(ret.Items, ReturnItem{Expr: &Star{}})
	} else {
		for _, item := range pi.AllProjectionItem() {
			var alias string
			if item.Symbol() != nil {
				alias = b.symbol(item.Symbol())
			}
			ret.Items = append(ret.Items, ReturnItem{Expr: b.expr(item.Expression()), Alias: alias})
		}
	}
	if isWith {
		return &With{Distinct: ret.Distinct, Items: ret.Items, OrderBy: ret.OrderBy, Skip: ret.Skip, Lim: ret.Lim, Where: w}
	}
	return &ret
}

func (b *astBuilder) orderItems(ctx parser.IOrderStContext) []SortItem {
	if ctx == nil {
		return nil
	}
	var out []SortItem
	for _, oi := range ctx.AllOrderItem() {
		desc := oi.DESCENDING() != nil || oi.DESC() != nil
		out = append(out, SortItem{Expr: b.expr(oi.Expression()), Desc: desc})
	}
	return out
}

// intLimit resolves SKIP/LIMIT to a non-negative integer literal (M1).
func (b *astBuilder) intLimit(ctx parser.IExpressionContext) int64 {
	e := b.expr(ctx)
	lit, ok := e.(*Literal)
	if !ok {
		b.fail(ctx, "SKIP/LIMIT must be an integer literal in the M1 surface")
		return 0
	}
	v, ok := lit.Value.(int64)
	if !ok || v < 0 {
		b.fail(ctx, "SKIP/LIMIT must be a non-negative integer literal in the M1 surface")
		return 0
	}
	return v
}

// ---------------------------------------------------------------------------
// patterns

// pattern lowers `patternPart (COMMA patternPart)*` into ONE Pattern
// holding every comma-separated part — `MATCH (a), (b)` is a single pattern
// with two parts, not two patterns.
func (b *astBuilder) pattern(ctx parser.IPatternContext) Pattern {
	var p Pattern
	for _, pp := range ctx.AllPatternPart() {
		p.Parts = append(p.Parts, b.patternPart(pp))
		if b.err != nil {
			return Pattern{}
		}
	}
	return p
}

func (b *astBuilder) patternPart(ctx parser.IPatternPartContext) PatternPart {
	pp := PatternPart{}
	if ctx.Symbol() != nil {
		pp.Variable = b.symbol(ctx.Symbol())
	}
	nodes, rels := b.patternElem(ctx.PatternElem())
	pp.Nodes = append(pp.Nodes, nodes...)
	pp.Rels = append(pp.Rels, rels...)
	return pp
}

// patternElem lowers a nodePattern plus its patternElemChain* suffixes.
// qppElemChain (quantified patterns, `(n)-[:R]->{1,3}`) is M1-unsupported.
func (b *astBuilder) patternElem(ctx parser.IPatternElemContext) ([]NodePattern, []RelPattern) {
	if ctx.PatternElem() != nil || len(ctx.AllQppElemChain()) > 0 {
		b.fail(ctx, "quantified path patterns are not in the M1 surface")
		return nil, nil
	}
	nodes := []NodePattern{b.node(ctx.NodePattern())}
	var rels []RelPattern
	for _, ch := range ctx.AllPatternElemChain() {
		rels = append(rels, b.rel(ch.RelationshipPattern()))
		nodes = append(nodes, b.node(ch.NodePattern()))
	}
	return nodes, rels
}

func (b *astBuilder) node(ctx parser.INodePatternContext) NodePattern {
	n := NodePattern{}
	if ctx.Symbol() != nil {
		n.Variable = b.symbol(ctx.Symbol())
	}
	if ctx.NodeLabels() != nil {
		n.Labels = b.labels(ctx.NodeLabels())
	}
	if ctx.Properties() != nil {
		n.Props = b.props(ctx.Properties())
	}
	return n
}

func (b *astBuilder) rel(ctx parser.IRelationshipPatternContext) RelPattern {
	r := RelPattern{Dir: DirBoth}
	switch {
	case ctx.LT() != nil && ctx.GT() != nil:
		r.Dir = DirBoth
	case ctx.LT() != nil:
		r.Dir = DirIn
	case ctx.GT() != nil:
		r.Dir = DirOut
	}
	if ctx.RelationDetail() != nil {
		rd := ctx.RelationDetail()
		if rd.Symbol() != nil {
			r.Variable = b.symbol(rd.Symbol())
		}
		if rd.RelationshipTypes() != nil {
			for _, n := range rd.RelationshipTypes().AllName() {
				r.Types = append(r.Types, b.name(n))
			}
		}
		if rd.RangeLit() != nil {
			r.Range = b.pathRange(rd.RangeLit())
		}
		if rd.Properties() != nil {
			r.Props = b.props(rd.Properties())
		}
	}
	return r
}

// pathRange lowers `*`, `*n`, `*a..b`, `*a..`, `*..b` (spec §8.1 ranges).
func (b *astBuilder) pathRange(ctx parser.IRangeLitContext) *PathRange {
	pr := &PathRange{}
	seenRange := false
	var before *int64 // value seen before the `..` (a in `*a..b` / `*a..`)
	for _, child := range ctx.GetChildren() {
		switch c := child.(type) {
		case *antlr.TerminalNodeImpl:
			if c.GetText() == ".." {
				seenRange = true
			}
		case parser.INumLitContext:
			v := b.intValue(c)
			if seenRange {
				pr.Max = &v
			} else {
				before = &v
			}
		}
	}
	if before != nil {
		pr.Min = before
		if !seenRange { // `*n` — a single bound
			pr.Max = before
		}
	}
	return pr
}

// intValue reads a NumLit as an int64 (M1 ranges must be integers).
func (b *astBuilder) intValue(ctx parser.INumLitContext) int64 {
	v, ok := b.num(ctx).(int64)
	if !ok {
		b.fail(ctx, "path range bounds must be integers")
		return 0
	}
	return v
}

func (b *astBuilder) labels(ctx parser.INodeLabelsContext) []string {
	var out []string
	for _, n := range ctx.AllName() {
		out = append(out, b.name(n))
	}
	return out
}

// props lowers a pattern's inline properties: a literal map, or an
// unsupported parameter (M1).
func (b *astBuilder) props(ctx parser.IPropertiesContext) map[string]Expr {
	if ctx.MapLit() != nil {
		m := ctx.MapLit().Accept(b).(*MapLit)
		out := make(map[string]Expr, len(m.Pairs))
		for _, p := range m.Pairs {
			out[p.Key] = p.Val
		}
		return out
	}
	b.fail(ctx, "parameter properties on patterns are not in the M1 surface")
	return nil
}

// ---------------------------------------------------------------------------
// expressions

func (b *astBuilder) expr(ctx antlr.ParseTree) Expr {
	if ctx == nil {
		return nil
	}
	out := ctx.Accept(b)
	if b.err != nil {
		return nil
	}
	e, ok := out.(Expr)
	if !ok {
		return nil
	}
	return e
}

func (b *astBuilder) VisitExpression(ctx *parser.ExpressionContext) interface{} {
	parts := ctx.AllXorExpression()
	acc := b.expr(parts[0])
	for i := 1; i < len(parts); i++ {
		acc = &Binary{Op: "OR", L: acc, R: b.expr(parts[i])}
	}
	return acc
}

func (b *astBuilder) VisitXorExpression(ctx *parser.XorExpressionContext) interface{} {
	parts := ctx.AllAndExpression()
	acc := b.expr(parts[0])
	for i := 1; i < len(parts); i++ {
		acc = &Binary{Op: "XOR", L: acc, R: b.expr(parts[i])}
	}
	return acc
}

func (b *astBuilder) VisitAndExpression(ctx *parser.AndExpressionContext) interface{} {
	parts := ctx.AllNotExpression()
	acc := b.expr(parts[0])
	for i := 1; i < len(parts); i++ {
		acc = &Binary{Op: "AND", L: acc, R: b.expr(parts[i])}
	}
	return acc
}

func (b *astBuilder) VisitNotExpression(ctx *parser.NotExpressionContext) interface{} {
	e := b.expr(ctx.ComparisonExpression())
	for range ctx.AllNOT() {
		e = &Unary{Op: "NOT", X: e}
	}
	return e
}

// VisitComparisonExpression lowers a comparison chain conjunctively:
// openCypher defines `a < b < c` as `a < b AND b < c`, not `(a < b) < c`.
// Each operand is lowered once and shared between the two comparisons it
// participates in.
func (b *astBuilder) VisitComparisonExpression(ctx *parser.ComparisonExpressionContext) interface{} {
	parts := ctx.AllStringListNullExpression()
	signs := ctx.AllComparisonSigns()
	if len(signs) == 0 {
		return b.expr(parts[0])
	}
	operands := make([]Expr, len(parts))
	for i, p := range parts {
		operands[i] = b.expr(p)
	}
	var acc Expr
	for i, s := range signs {
		cmp := Expr(&Comparison{Op: comparisonOp(s), L: operands[i], R: operands[i+1]})
		if acc == nil {
			acc = cmp
		} else {
			acc = &Binary{Op: "AND", L: acc, R: cmp}
		}
	}
	return acc
}

func comparisonOp(ctx parser.IComparisonSignsContext) string {
	switch {
	case ctx.ASSIGN() != nil:
		return "="
	case ctx.NOT_EQUAL() != nil:
		return "<>"
	case ctx.LT() != nil:
		return "<"
	case ctx.LE() != nil:
		return "<="
	case ctx.GT() != nil:
		return ">"
	default:
		return ">="
	}
}

func (b *astBuilder) VisitStringListNullExpression(ctx *parser.StringListNullExpressionContext) interface{} {
	base := b.expr(ctx.AddSubExpression())
	switch {
	case ctx.NullExpression() != nil:
		return &IsNull{X: base, Not: ctx.NullExpression().NOT() != nil}
	case ctx.InExpression() != nil:
		return &In{X: base, List: b.expr(ctx.InExpression().AddSubExpression())}
	case ctx.StringExpression() != nil:
		se := ctx.StringExpression()
		return &StringExpr{L: base, R: b.expr(se.AddSubExpression()), Op: b.stringOp(se.StringExpPrefix())}
	default:
		return base
	}
}

func (b *astBuilder) stringOp(ctx parser.IStringExpPrefixContext) string {
	switch {
	case ctx.STARTS() != nil:
		return "STARTS WITH"
	case ctx.ENDS() != nil:
		return "ENDS WITH"
	default:
		return "CONTAINS"
	}
}

func (b *astBuilder) VisitAddSubExpression(ctx *parser.AddSubExpressionContext) interface{} {
	var acc Expr
	op := "+"
	for _, child := range ctx.GetChildren() {
		switch c := child.(type) {
		case parser.IMultDivExpressionContext:
			e := b.expr(c)
			if acc == nil {
				acc = e
			} else {
				acc = &Binary{Op: op, L: acc, R: e}
			}
		case *antlr.TerminalNodeImpl:
			op = c.GetText()
		}
	}
	return acc
}

func (b *astBuilder) VisitMultDivExpression(ctx *parser.MultDivExpressionContext) interface{} {
	var acc Expr
	op := "*"
	for _, child := range ctx.GetChildren() {
		switch c := child.(type) {
		case parser.IPowerExpressionContext:
			e := b.expr(c)
			if acc == nil {
				acc = e
			} else {
				acc = &Binary{Op: op, L: acc, R: e}
			}
		case *antlr.TerminalNodeImpl:
			op = c.GetText()
		}
	}
	return acc
}

// VisitPowerExpression folds right-to-left: `^` is right-associative in
// Cypher as in mathematics, so 2^3^2 is 2^(3^2) = 512, not (2^3)^2 = 64.
func (b *astBuilder) VisitPowerExpression(ctx *parser.PowerExpressionContext) interface{} {
	parts := ctx.AllUnaryAddSubExpression()
	acc := b.expr(parts[len(parts)-1])
	for i := len(parts) - 2; i >= 0; i-- {
		acc = &Binary{Op: "^", L: b.expr(parts[i]), R: acc}
	}
	return acc
}

func (b *astBuilder) VisitUnaryAddSubExpression(ctx *parser.UnaryAddSubExpressionContext) interface{} {
	e := b.expr(ctx.AtomicExpression())
	if ctx.PLUS() != nil {
		return &Unary{Op: "+", X: e}
	}
	if ctx.SUB() != nil {
		return &Unary{Op: "-", X: e}
	}
	return e
}

func (b *astBuilder) VisitAtomicExpression(ctx *parser.AtomicExpressionContext) interface{} {
	e := b.expr(ctx.PropertyOrLabelExpression())
	for _, le := range ctx.AllListExpression() {
		e = b.listAccess(e, le)
	}
	return e
}

// listAccess lowers base[i] / base[a..b].
func (b *astBuilder) listAccess(base Expr, ctx parser.IListExpressionContext) Expr {
	if ctx.RANGE() != nil {
		from, to := b.sliceBounds(ctx)
		return &Slice{Base: base, From: from, To: to}
	}
	e := b.expr(ctx.AllExpression()[0])
	return &Index{Base: base, I: e}
}

// sliceBounds resolves the From/To bounds of a `base[a..b]` list expression.
// The grammar is `LBRACK (expression? RANGE expression? | expression) RBRACK`,
// so either bound may be absent and position alone does not say which: in
// `xs[..2]` the only expression follows the `..`. Walk the children and let
// the RANGE terminal decide.
func (b *astBuilder) sliceBounds(ctx parser.IListExpressionContext) (from, to Expr) {
	seenRange := false
	for _, child := range ctx.GetChildren() {
		switch c := child.(type) {
		case *antlr.TerminalNodeImpl:
			if c.GetText() == ".." {
				seenRange = true
			}
		case parser.IExpressionContext:
			if seenRange {
				to = b.expr(c)
			} else {
				from = b.expr(c)
			}
		}
	}
	return from, to
}

func (b *astBuilder) VisitPropertyOrLabelExpression(ctx *parser.PropertyOrLabelExpressionContext) interface{} {
	e := b.expr(ctx.PropertyExpression())
	if ctx.NodeLabels() != nil {
		return &LabelCheck{Base: e, Labels: b.labels(ctx.NodeLabels())}
	}
	return e
}

func (b *astBuilder) VisitPropertyExpression(ctx *parser.PropertyExpressionContext) interface{} {
	e := b.expr(ctx.Atom())
	for _, n := range ctx.AllName() {
		e = &Property{Base: e, Prop: b.name(n)}
	}
	return e
}

func (b *astBuilder) VisitAtom(ctx *parser.AtomContext) interface{} {
	switch {
	case ctx.Literal() != nil:
		return ctx.Literal().Accept(b)
	case ctx.Parameter() != nil:
		return ctx.Parameter().Accept(b)
	case ctx.CountAll() != nil:
		return &CountAll{}
	case ctx.ParenthesizedExpression() != nil:
		return ctx.ParenthesizedExpression().Accept(b)
	case ctx.FunctionInvocation() != nil:
		return ctx.FunctionInvocation().Accept(b)
	case ctx.Symbol() != nil:
		return &Variable{Name: b.symbol(ctx.Symbol())}
	case ctx.CaseExpression() != nil:
		b.fail(ctx.CaseExpression(), "CASE expressions are not in the M1 surface (v1)")
	case ctx.ListComprehension() != nil:
		b.fail(ctx.ListComprehension(), "list comprehensions are not in the M1 surface (v1)")
	case ctx.PatternComprehension() != nil:
		b.fail(ctx.PatternComprehension(), "pattern comprehensions are not in the M1 surface (v1)")
	case ctx.FilterWith() != nil:
		b.fail(ctx.FilterWith(), "filter functions (ALL/ANY/NONE/SINGLE) are not in the M1 surface (v1)")
	case ctx.RelationshipsChainPattern() != nil:
		b.fail(ctx.RelationshipsChainPattern(), "nested path expressions are not in the M1 surface (v1)")
	case ctx.SubqueryExist() != nil:
		b.fail(ctx.SubqueryExist(), "EXISTS subqueries are not in the M1 surface (v1)")
	}
	return nil
}

func (b *astBuilder) VisitParenthesizedExpression(ctx *parser.ParenthesizedExpressionContext) interface{} {
	return ctx.Expression().Accept(b)
}

func (b *astBuilder) VisitLiteral(ctx *parser.LiteralContext) interface{} {
	switch {
	case ctx.BoolLit() != nil:
		return &Literal{Value: ctx.BoolLit().TRUE() != nil}
	case ctx.NULL_W() != nil:
		return &Literal{Value: nil}
	case ctx.NumLit() != nil:
		return &Literal{Value: b.num(ctx.NumLit())}
	case ctx.StringLit() != nil:
		return &Literal{Value: unquote(ctx.StringLit().STRING_LITERAL().GetText())}
	case ctx.CharLit() != nil:
		return &Literal{Value: unquote(ctx.CharLit().CHAR_LITERAL().GetText())}
	case ctx.ListLit() != nil:
		l := &ListLit{}
		if ec := ctx.ListLit().ExpressionChain(); ec != nil {
			for _, e := range ec.AllExpression() {
				l.Items = append(l.Items, b.expr(e))
			}
		}
		return l
	default:
		return ctx.MapLit().Accept(b)
	}
}

func (b *astBuilder) VisitMapLit(ctx *parser.MapLitContext) interface{} {
	m := &MapLit{}
	for _, mp := range ctx.AllMapPair() {
		m.Pairs = append(m.Pairs, MapPair{Key: b.name(mp.Name()), Val: b.expr(mp.Expression())})
	}
	return m
}

func (b *astBuilder) VisitParameter(ctx *parser.ParameterContext) interface{} {
	if ctx.Symbol() != nil {
		return &Parameter{Name: b.symbol(ctx.Symbol())}
	}
	return &Parameter{Name: ctx.NumLit().DIGIT().GetText()}
}

func (b *astBuilder) VisitFunctionInvocation(ctx *parser.FunctionInvocationContext) interface{} {
	f := &FuncCall{Name: b.invocationName(ctx.InvocationName()), Distinct: ctx.DISTINCT() != nil}
	if ec := ctx.ExpressionChain(); ec != nil {
		for _, e := range ec.AllExpression() {
			f.Args = append(f.Args, b.expr(e))
		}
	}
	return f
}

func (b *astBuilder) invocationName(ctx parser.IInvocationNameContext) string {
	parts := make([]string, 0, ctx.GetChildCount())
	for _, s := range ctx.AllSymbol() {
		parts = append(parts, b.symbol(s))
	}
	return strings.Join(parts, ".")
}

// ---------------------------------------------------------------------------
// names

func (b *astBuilder) name(ctx parser.INameContext) string {
	if ctx.Symbol() != nil {
		return b.symbol(ctx.Symbol())
	}
	return ctx.GetText()
}

func (b *astBuilder) symbol(ctx parser.ISymbolContext) string {
	t := ctx.GetText()
	if len(t) >= 2 && t[0] == '`' {
		return t[1 : len(t)-1]
	}
	return t
}

// parseNum converts a DIGIT token text to int64 or float64. An out-of-range
// literal is an error rather than a saturated bound: strconv returns
// math.MaxInt64 (or ±Inf) alongside ErrRange, and silently accepting that
// would substitute a different number for the one the user wrote.
func parseNum(text string) (any, error) {
	s := strings.ReplaceAll(text, "_", "")
	low := strings.ToLower(s)
	if strings.Contains(s, ".") || (strings.ContainsAny(low, "e") &&
		!strings.HasPrefix(low, "0x")) {
		if strings.HasSuffix(low, "f") || strings.HasSuffix(low, "d") {
			s = s[:len(s)-1]
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	}
	n, err := strconv.ParseInt(s, 0, 64)
	if err != nil {
		return nil, err
	}
	return n, nil
}

// num lowers a NumLit, reporting an out-of-range or malformed literal as a
// positioned syntax error.
func (b *astBuilder) num(ctx parser.INumLitContext) any {
	v, err := parseNum(ctx.DIGIT().GetText())
	if err != nil {
		if b.err == nil {
			b.err = &Error{
				Kind: KindSyntax,
				Line: ctx.GetStart().GetLine(),       // ANTLR lines are 1-based
				Col:  ctx.GetStart().GetColumn() + 1, // ANTLR columns are 0-based
				Msg:  "numeric literal out of range: " + ctx.DIGIT().GetText(),
			}
		}
		return int64(0)
	}
	return v
}

// unquote unescapes a Cypher string/char literal. Cypher single- and
// double-quoted forms are equivalent; escapes are \b \t \n \f \r \" \' \\,
// octal (\0..\377), and \uXXXX (one or more 'u'). strconv.Unquote does not
// apply (single-quote is a Go rune; multi-'u' unicode is Cypher-only).
func unquote(text string) string {
	if len(text) < 2 {
		return text
	}
	body := text[1 : len(text)-1]
	if !strings.ContainsRune(body, '\\') {
		return body
	}
	var sb strings.Builder
	sb.Grow(len(body))
	for i := 0; i < len(body); {
		c := body[i]
		if c != '\\' || i+1 >= len(body) {
			sb.WriteByte(c)
			i++
			continue
		}
		switch body[i+1] {
		case 'b':
			sb.WriteByte('\b')
			i += 2
		case 't':
			sb.WriteByte('\t')
			i += 2
		case 'n':
			sb.WriteByte('\n')
			i += 2
		case 'f':
			sb.WriteByte('\f')
			i += 2
		case 'r':
			sb.WriteByte('\r')
			i += 2
		case '\\', '\'', '"':
			sb.WriteByte(body[i+1])
			i += 2
		case 'u': // \u+XXXX — one or more 'u'
			j := i + 1
			for j < len(body) && body[j] == 'u' {
				j++
			}
			if j+4 <= len(body) {
				if r, err := strconv.ParseUint(body[j:j+4], 16, 32); err == nil {
					sb.WriteRune(rune(r))
					i = j + 4
					continue
				}
			}
			sb.WriteByte(c) // malformed: keep the backslash verbatim
			i++
		default: // octal escape: \0..\377 (1–3 digits)
			j := i + 1
			for j < len(body) && j < i+4 && body[j] >= '0' && body[j] <= '7' {
				j++
			}
			if j > i+1 {
				if v, err := strconv.ParseUint(body[i+1:j], 8, 32); err == nil {
					sb.WriteByte(byte(v))
					i = j
					continue
				}
			}
			sb.WriteByte(c)
			i++
		}
	}
	return sb.String()
}

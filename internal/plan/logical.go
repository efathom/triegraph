// Package plan turns a parsed Cypher statement into a physical operator
// tree, choosing anchors and expand directions from per-partition statistics
// and routing cyclic pattern SCCs to LTJ intersection (spec §8.3, §8.4).
package plan

import (
	"fmt"
	"sort"
	"strings"

	"triegraph/internal/catalog"
	"triegraph/internal/cypher"
	"triegraph/internal/pattern"
	"triegraph/internal/procs"
)

// Node is one logical plan operator. The tree is rewritten by rbo.go and
// lowered to exec.Operator by physical.go.
type Node interface {
	children() []Node
	String() string
}

// Scan binds Var by scanning a label index.
type Scan struct {
	Var   string
	Label uint16 // 0 = unconstrained
	// Est is filled in by the cost model.
	Est float64
}

// ExtIDSeek binds Var to the single vertex whose external id is ExtID,
// resolved through the ext-id dictionary instead of by scanning Label.
//
// The dictionary maps (label, external id) to a vid exactly -- it is what
// the loader allocates vids through -- so this is a point lookup where
// the alternative reads the whole label and discards all but one row.
// With LDBC SF1 loaded that scan was about 24 ms under every seeded
// Interactive query.
//
// ExtID stays an expression rather than a resolved number because the
// plan is cached: cypher.Literal carries the parameter name a caching
// planner must read through, and baking the value in would let two
// queries differing only in $personId share an entry, with the second
// seeking the first one's vertex.
type ExtIDSeek struct {
	Var   string
	Label uint16
	ExtID cypher.Expr
}

// ExpandOp binds To from the adjacency of From.
type ExpandOp struct {
	Input    Node
	From, To string
	// Rel, when set, binds the relationship too: one row per edge rather
	// than per neighbour (see exec.ExpandEdges).
	Rel   string
	Types []uint16
	Dir   cypher.Direction
	Est   float64
}

// Intersect is the WCOJ operator: Bind is the intersection of the
// adjacency of every entry in Via (spec §8.4).
//
// It is emitted whenever a variable has two or more already-bound
// neighbours, cyclic or not. The intersection of the neighbourhoods is
// exactly the conjunction of those relationship constraints, so using it
// unconditionally is what keeps the extra relationships in the plan;
// cyclicity only decides whether it is also the *cheap* choice.
type Intersect struct {
	Input Node
	Bind  string
	Via   []IntersectLeg
	Est   float64
}

// IntersectLeg is one relation participating in the intersection.
type IntersectLeg struct {
	Var   string // already-bound variable
	Types []uint16
	Dir   cypher.Direction // direction from Var toward the bound variable
	// Rel is the pattern's relationship variable on this leg, if named.
	// Only an Expand can bind it; see planMatch.
	Rel string
}

// LabelFilter keeps rows whose Var carries every label in Labels.
//
// A label constrains a variable no matter how it was bound. Applying labels
// only at the anchor scan lets `(p:Person)-[:R]->(c:Country)` anchored on
// Country return non-Person rows for p.
type LabelFilter struct {
	Input  Node
	Var    string
	Labels []uint16
}

// RelUnique enforces Cypher's relationship isomorphism: within one MATCH,
// two distinct pattern relationships may not bind the same graph edge.
type RelUnique struct {
	Input Node
	Rels  []RelRef
}

// RelRef is one pattern relationship with its endpoints resolved to
// variable names — what the uniqueness check needs at run time.
type RelRef struct {
	From, To string
	Types    []uint16
	Both     bool // undirected: the endpoint pair is unordered
	// Var is the relationship variable, if named. When both relationships
	// of a pair are bound, the check compares the edges themselves.
	Var string
}

// ProductOp is the cross product of two subplans that share no variable —
// a MATCH with several connected components, or two MATCH clauses with
// nothing in common.
type ProductOp struct {
	Left, Right Node
}

// ProcedureCall evaluates a CALL and emits its rows.
//
// ONCE, not per input row. Procedure arguments may not reference bound
// variables (validated in procedure.go), so every call is uncorrelated by
// construction, and a CALL after a MATCH is therefore an ordinary ProductOp
// over this node with no correlation analysis anywhere. That restriction is
// not incidental: every procedure here is a whole-graph run, so a per-row
// invocation would be one cluster-wide job per row.
type ProcedureCall struct {
	Sig    procs.Signature
	Args   []cypher.Expr
	Yields []cypher.YieldItem
	// TopK, when set, asks the procedure for only its best K rows by Column.
	// Set by pushTopK after Build, never by the builder itself.
	TopK *TopK
	Est  float64
}

func (p *ProcedureCall) children() []Node { return nil }

func (p *ProcedureCall) String() string {
	cols := make([]string, len(p.Yields))
	for i, y := range p.Yields {
		cols[i] = y.Alias
	}
	s := fmt.Sprintf("Procedure(%s) yields %s", p.Sig.Name, strings.Join(cols, ", "))
	if p.TopK != nil {
		dir := "asc"
		if p.TopK.Desc {
			dir = "desc"
		}
		s += fmt.Sprintf("  top %d by %s %s", p.TopK.K, p.TopK.Column, dir)
	}
	return s
}

// TopK is an ORDER BY ... LIMIT pushed into a procedure.
type TopK struct {
	// Column is the procedure's value column — the non-vid one. Ranking by
	// vid is not expressible here; see pushTopK for why it declines.
	Column string
	Desc   bool
	K      int64
}

type FilterOp struct {
	Input Node
	Pred  cypher.Expr
}

type ProjectOp struct {
	Input Node
	Items []ProjectItem
	// Keep, when non-nil, prunes the output to these aliases. It is how a
	// hidden ORDER BY column is dropped after the sort without
	// re-evaluating anything.
	Keep []string
}

// ProjectItem is one output column.
type ProjectItem struct {
	Expr  cypher.Expr
	Alias string // output name; never empty after Build
}

// AggregateOp groups its input by column names and emits one row per group.
// Its input is always a ProjectOp that has already reduced every grouping
// key and aggregate argument to a plain column, so this node never
// evaluates an expression itself.
//
// GroupBy with no Aggs is DISTINCT.
type AggregateOp struct {
	Input   Node
	GroupBy []string
	Aggs    []AggItem
}

// AggItem is one aggregate column.
type AggItem struct {
	Func     string // "count", "count*", "sum", "min", "max", "avg"
	Arg      string // input column name; "" for count(*)
	Distinct bool
	Out      string // output column name
}

type SortOp struct {
	Input Node
	Keys  []SortKey
}

// SortKey names an input COLUMN, not an expression: the builder resolves
// every ORDER BY expression to a projected column (adding a hidden one when
// the expression was not returned), because Sort runs above the projection
// and can only see what was projected.
type SortKey struct {
	Col  string
	Desc bool
}

type LimitOp struct {
	Input      Node
	Skip, Take int64 // Take < 0 means unbounded
}

type UnwindOp struct {
	Input Node
	Expr  cypher.Expr
	As    string
}

// MergeOp matches or creates a MERGE pattern once per input row; see
// exec.Merge. Like CreateOp it keeps names, which Compile resolves (and
// registers: a MERGE may create what it names).
type MergeOp struct {
	Input    Node // nil: one driving row
	Nodes    []MergeNodeSpec
	Rel      *MergeRelSpec // nil: a node MERGE
	OnMatch  []cypher.SetItem
	OnCreate []cypher.SetItem
}

// MergeNodeSpec is one node of a MERGE. Bound means the variable was
// bound by an earlier clause, and the node is referenced, not matched.
type MergeNodeSpec struct {
	Var    string
	Bound  bool
	Labels []string
	Props  map[string]cypher.Expr
}

// MergeRelSpec is the relationship of a MERGE between Nodes[0] and
// Nodes[1], in the direction written. Loop: both ends are one variable.
type MergeRelSpec struct {
	Var   string
	Type  string
	Dir   cypher.Direction
	Loop  bool
	Props map[string]cypher.Expr
}

func (n *Scan) children() []Node        { return nil }
func (n *ExtIDSeek) children() []Node   { return nil }
func (n *ExpandOp) children() []Node    { return []Node{n.Input} }
func (n *Intersect) children() []Node   { return []Node{n.Input} }
func (n *LabelFilter) children() []Node { return []Node{n.Input} }
func (n *RelUnique) children() []Node   { return []Node{n.Input} }
func (n *ProductOp) children() []Node   { return []Node{n.Left, n.Right} }
func (n *FilterOp) children() []Node    { return []Node{n.Input} }
func (n *ProjectOp) children() []Node   { return []Node{n.Input} }
func (n *AggregateOp) children() []Node { return []Node{n.Input} }
func (n *SortOp) children() []Node      { return []Node{n.Input} }
func (n *LimitOp) children() []Node     { return []Node{n.Input} }
func (n *UnwindOp) children() []Node    { return []Node{n.Input} }
func (n *MergeOp) children() []Node     { return optional(n.Input) }

func (n *Scan) String() string {
	if n.Label == 0 {
		return fmt.Sprintf("ScanAll(%s)", n.Var)
	}
	return fmt.Sprintf("ScanAllByLabel(%s:%d)", n.Var, n.Label)
}
func (n *ExtIDSeek) String() string {
	return fmt.Sprintf("SeekByExtID(%s:%d)", n.Var, n.Label)
}
func (n *ExpandOp) String() string {
	if n.Rel != "" {
		return fmt.Sprintf("Expand(%s-[%s]->%s, dir=%d, types=%v)", n.From, n.Rel, n.To, n.Dir, n.Types)
	}
	return fmt.Sprintf("Expand(%s->%s, dir=%d, types=%v)", n.From, n.To, n.Dir, n.Types)
}
func (n *Intersect) String() string {
	vs := make([]string, len(n.Via))
	for i, l := range n.Via {
		vs[i] = l.Var
	}
	return fmt.Sprintf("LTJIntersect(%s from %s)", n.Bind, strings.Join(vs, "∩"))
}
func (n *LabelFilter) String() string { return fmt.Sprintf("FilterByLabel(%s:%v)", n.Var, n.Labels) }
func (n *RelUnique) String() string   { return fmt.Sprintf("RelationshipUniqueness(%d)", len(n.Rels)) }
func (n *ProductOp) String() string   { return "CartesianProduct" }
func (n *FilterOp) String() string    { return "Filter" }
func (n *AggregateOp) String() string {
	return fmt.Sprintf("Aggregate(by=%v, aggs=%d)", n.GroupBy, len(n.Aggs))
}
func (n *SortOp) String() string   { return "Sort" }
func (n *LimitOp) String() string  { return "Limit" }
func (n *UnwindOp) String() string { return fmt.Sprintf("Unwind(%s)", n.As) }
func (n *MergeOp) String() string {
	if n.Rel != nil {
		return fmt.Sprintf("Merge(%s-[:%s]-%s)", n.Nodes[0].Var, n.Rel.Type, n.Nodes[1].Var)
	}
	return fmt.Sprintf("Merge(%s)", n.Nodes[0].Var)
}

func (n *ProjectOp) String() string {
	if n.Keep != nil {
		return fmt.Sprintf("Produce(%s)", strings.Join(n.Keep, ", "))
	}
	cols := make([]string, len(n.Items))
	for i, it := range n.Items {
		cols[i] = it.Alias
	}
	return fmt.Sprintf("Produce(%s)", strings.Join(cols, ", "))
}

// Edge is one pattern relationship, resolved to catalog ids.
type Edge struct {
	From, To int // indices into the returned Graph.Vars
	Types    []uint16
	Dir      cypher.Direction
	Var      string
}

// PatternGraph flattens a MATCH clause into the variable graph that
// core/pattern decomposes, resolving labels and inline property maps at the
// same time. Undirected relationships contribute both arcs, which is what
// makes an undirected cycle detectable as a cyclic SCC.
//
// Anonymous nodes get a generated variable name and keep their labels and
// property predicates: `(a)-[:R]->(:Person)` constrains the target just as
// much as the named form does.
func PatternGraph(m *cypher.Match, cat catalog.Catalog) (*Pattern, error) {
	p := &Pattern{
		Labels: map[string][]uint16{},
		index:  map[string]int{},
	}
	varIndex := func(name string) (string, int) {
		if name == "" { // anonymous node: give it a unique internal name
			p.anon++
			name = fmt.Sprintf("$anon%d", p.anon)
		}
		if i, ok := p.index[name]; ok {
			return name, i
		}
		i := len(p.Vars)
		p.Vars = append(p.Vars, name)
		p.index[name] = i
		return name, i
	}

	for _, pat := range m.Patterns {
		for _, part := range pat.Parts {
			if part.Variable != "" {
				return nil, fmt.Errorf("plan: named path %q is not supported yet", part.Variable)
			}
			idx := make([]int, len(part.Nodes))
			for i, n := range part.Nodes {
				name, at := varIndex(n.Variable)
				idx[i] = at
				for _, ln := range n.Labels {
					id, ok := cat.LabelID(ln)
					if !ok {
						return nil, fmt.Errorf("plan: unknown label %q", ln)
					}
					p.Labels[name] = appendUnique(p.Labels[name], id)
				}
				// `{k: v}` on a node is sugar for `WHERE n.k = v`.
				for _, k := range sortedKeys(n.Props) {
					p.Props = append(p.Props, &cypher.Comparison{
						Op: "=",
						L:  &cypher.Property{Base: &cypher.Variable{Name: name}, Prop: k},
						R:  n.Props[k],
					})
				}
			}
			for i, r := range part.Rels {
				if r.Range != nil {
					return nil, fmt.Errorf(
						"plan: variable-length relationship %q is not supported yet (M1-7)", r.Variable)
				}
				if len(r.Props) > 0 {
					return nil, fmt.Errorf(
						"plan: relationship property predicates are not supported yet " +
							"(relationships are not bound in M1)")
				}
				types := make([]uint16, 0, len(r.Types))
				for _, tn := range r.Types {
					id, ok := cat.EdgeTypeID(tn)
					if !ok {
						return nil, fmt.Errorf("plan: unknown relationship type %q", tn)
					}
					types = append(types, id)
				}
				from, to := idx[i], idx[i+1]
				p.Edges = append(p.Edges, Edge{From: from, To: to, Types: types, Dir: r.Dir, Var: r.Variable})
				if r.Variable != "" {
					p.RelVars = appendUniqueStr(p.RelVars, r.Variable)
				}
				switch r.Dir {
				case cypher.DirOut:
					p.Arcs = append(p.Arcs, [2]int{from, to})
				case cypher.DirIn:
					p.Arcs = append(p.Arcs, [2]int{to, from})
				default: // DirBoth contributes both arcs
					p.Arcs = append(p.Arcs, [2]int{from, to}, [2]int{to, from})
				}
			}
		}
	}
	return p, nil
}

// Pattern is one MATCH clause flattened into a variable graph.
type Pattern struct {
	Vars    []string
	Arcs    [][2]int
	Edges   []Edge
	Labels  map[string][]uint16
	Props   []cypher.Expr // predicates from inline `{k: v}` maps
	RelVars []string      // relationship variables the user named

	index map[string]int
	anon  int
}

// Graph converts to the core/pattern graph the SCC decomposition wants.
func (p *Pattern) Graph() pattern.Graph { return pattern.Graph{Vars: p.Vars, Arcs: p.Arcs} }

func appendUnique(s []uint16, v uint16) []uint16 {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}

func appendUniqueStr(s []string, v string) []string {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}

func sortedKeys(m map[string]cypher.Expr) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out) // deterministic plans
	return out
}

// Build lowers a parsed statement to a logical plan.
//
// Build does NOT modify st: predicate pushdown works on its own copy of the
// conjunct list, so the same statement can be planned repeatedly (an
// EXPLAIN followed by a RUN, or a re-plan after a cache eviction) and get
// the same plan every time.
func Build(st *cypher.Statement, cat catalog.Catalog, s Stats) (Node, error) {
	if len(st.Unions) > 0 {
		// The visitor parses UNION branches; the planner has no operator
		// for them. Name the construct so the error is actionable.
		kind := "UNION"
		for _, u := range st.Unions {
			if u.All {
				kind = "UNION ALL"
				break
			}
		}
		return nil, fmt.Errorf("plan: %s is not supported yet", kind)
	}
	b := &builder{cat: cat, stats: s, bound: map[string]bool{}, rels: map[string]bool{}}
	n, err := b.clauses(st.Clauses)
	if err != nil {
		return nil, err
	}
	// Turn an equality on the external id into a point lookup before
	// estimating, so the estimate reflects the one row a seek returns
	// rather than the label it would have scanned.
	n = extIDSeeks(n, cat)
	// Push an ORDER BY ... LIMIT into a procedure before estimating, so the
	// estimate reflects the rows the fragments will actually return.
	pushTopK(n)
	// Populate cardinality estimates so EXPLAIN can render them.
	EstimateRows(n, s)
	return n, nil
}

type builder struct {
	cat   catalog.Catalog
	stats Stats
	bound map[string]bool
	// rels are the bound variables known to be relationships, which SET
	// and REMOVE refuse. A projection forgets them; the write operators
	// refuse a relationship they meet at run time too.
	rels   map[string]bool
	serial int
	// read is a reading clause with no Eager after it yet, which a later
	// write needs (see beforeWrite); unread a write with none, which a
	// later read needs (see beforeRead). wrote is any write so far.
	read, wrote, unread bool
	// Likewise for property and label values: valueRead is a clause that
	// read some, changed one that may have changed some (SET, REMOVE,
	// DELETE, and MERGE's SETs), deleted a DELETE, with no Eager after.
	// See betweenClauses.
	valueRead, changed, deleted bool
}

// col mints a synthetic column name. The space character keeps it out of
// any name a Cypher identifier could produce, so it can never shadow a user
// alias.
func (b *builder) col(prefix string) string {
	b.serial++
	return fmt.Sprintf(" %s%d", prefix, b.serial)
}

func (b *builder) clauses(cs []cypher.Clause) (Node, error) {
	var cur Node
	for _, c := range cs {
		var err error
		if isReadingClause(c) {
			cur = b.beforeRead(cur)
		}
		cur = b.betweenClauses(cur, c)
		switch t := c.(type) {
		case *cypher.Create:
			cur, err = b.create(cur, t)
		case *cypher.Set:
			cur, err = b.set(cur, t)
		case *cypher.Remove:
			cur, err = b.remove(cur, t)
		case *cypher.Delete:
			cur, err = b.delete(cur, t)
		case *cypher.Match:
			cur, err = b.planMatch(cur, t)
		case *cypher.Unwind:
			cur = &UnwindOp{Input: cur, Expr: t.Expr, As: t.As}
			b.bound[t.As] = true
		case *cypher.Call:
			cur, err = b.call(cur, t)
		case *cypher.Merge:
			cur, err = b.merge(cur, t)
		case *cypher.Return:
			cur, err = b.projection(cur, t.Items, t.Distinct, t.OrderBy, t.Skip, t.Lim, nil)
		case *cypher.With:
			cur, err = b.projection(cur, t.Items, t.Distinct, t.OrderBy, t.Skip, t.Lim, t.Where)
		default:
			// The visitor parses the full write surface; the planner only
			// lowers a subset. Name the Cypher construct, not the Go type,
			// so the error tells the user what to rewrite.
			err = fmt.Errorf("plan: %s is not supported yet", clauseName(c))
		}
		if err != nil {
			return nil, err
		}
		if isReadingClause(c) {
			b.read = true
		}
		b.afterClause(c)
	}
	if cur == nil {
		return nil, fmt.Errorf("plan: statement produced no plan")
	}
	if len(cs) > 0 && isWriteClause(cs[len(cs)-1]) {
		// No RETURN: the statement's rows are pulled for their writes and
		// none is returned.
		if d, ok := cur.(*DeleteOp); ok {
			d.Last = true
		}
		cur = &EmptyResultOp{Input: cur}
	}
	return cur, nil
}

func flip(d cypher.Direction) cypher.Direction {
	switch d {
	case cypher.DirOut:
		return cypher.DirIn
	case cypher.DirIn:
		return cypher.DirOut
	}
	return cypher.DirBoth
}

func (b *builder) merge(in Node, m *cypher.Merge) (Node, error) {
	part := m.Part
	switch {
	case part.Variable != "":
		return nil, fmt.Errorf("plan: a named path in MERGE (%q) is not supported yet", part.Variable)
	case len(part.Rels) > 1:
		return nil, fmt.Errorf("plan: MERGE of a pattern with more than one relationship is not supported yet")
	}
	op := &MergeOp{OnMatch: m.OnMatch, OnCreate: m.OnCreate}
	for _, n := range part.Nodes {
		spec := MergeNodeSpec{Var: n.Variable, Labels: n.Labels, Props: n.Props}
		if n.Variable != "" && b.bound[n.Variable] {
			if len(part.Rels) == 0 {
				return nil, fmt.Errorf("plan: variable %q is already bound; MERGE (%s) would match or create it again",
					n.Variable, n.Variable)
			}
			if len(n.Labels) > 0 || len(n.Props) > 0 {
				return nil, fmt.Errorf(
					"plan: variable %q is already bound; MERGE cannot add labels or properties to it", n.Variable)
			}
			spec.Bound = true
		}
		op.Nodes = append(op.Nodes, spec)
	}
	if len(part.Rels) == 1 {
		r := part.Rels[0]
		switch {
		case r.Range != nil:
			return nil, fmt.Errorf("plan: MERGE cannot create a variable-length relationship")
		case len(r.Types) != 1:
			return nil, fmt.Errorf("plan: a relationship in MERGE needs exactly one type, got %d", len(r.Types))
		case r.Variable != "" && b.bound[r.Variable]:
			return nil, fmt.Errorf("plan: variable %q is already bound; MERGE matches or creates a relationship", r.Variable)
		}
		a, z := part.Nodes[0], part.Nodes[1]
		loop := a.Variable != "" && a.Variable == z.Variable
		if loop {
			if len(z.Labels) > 0 || len(z.Props) > 0 {
				return nil, fmt.Errorf(
					"plan: variable %q is already bound; MERGE cannot add labels or properties to it", z.Variable)
			}
			op.Nodes[1] = op.Nodes[0]
			op.Nodes[1].Labels, op.Nodes[1].Props = nil, nil
		}
		op.Rel = &MergeRelSpec{Var: r.Variable, Type: r.Types[0], Dir: r.Dir, Loop: loop, Props: r.Props}
	}
	for _, n := range op.Nodes {
		if n.Var != "" {
			b.bound[n.Var] = true
		}
	}
	if op.Rel != nil && op.Rel.Var != "" {
		b.bound[op.Rel.Var] = true
		b.rels[op.Rel.Var] = true
	}
	if err := b.checkSetItems("ON MATCH SET", m.OnMatch); err != nil {
		return nil, err
	}
	if err := b.checkSetItems("ON CREATE SET", m.OnCreate); err != nil {
		return nil, err
	}
	op.Input = b.beforeWrite(in)
	return op, nil
}

// clauseName renders a clause as the Cypher keyword the user wrote, for
// unsupported-construct errors.
func clauseName(c cypher.Clause) string {
	switch c.(type) {
	case *cypher.Match:
		return "MATCH"
	case *cypher.Unwind:
		return "UNWIND"
	case *cypher.Create:
		return "CREATE"
	case *cypher.Merge:
		return "MERGE"
	case *cypher.Delete:
		return "DELETE"
	case *cypher.Set:
		return "SET"
	case *cypher.Remove:
		return "REMOVE"
	case *cypher.Return:
		return "RETURN"
	case *cypher.With:
		return "WITH"
	default:
		return fmt.Sprintf("clause %T", c)
	}
}

// Children returns a node's child nodes (exported for the server layer).
func Children(n Node) []Node { return n.children() }

// Columns returns the output column names of the outermost projection.
func Columns(n Node) []string {
	switch t := n.(type) {
	case nil, *EmptyResultOp:
		return nil
	case *ProjectOp:
		if t.Keep != nil {
			return append([]string(nil), t.Keep...)
		}
		out := make([]string, len(t.Items))
		for i, it := range t.Items {
			out[i] = it.Alias
		}
		return out
	default:
		if cs := n.children(); len(cs) > 0 {
			return Columns(cs[0])
		}
		return nil
	}
}

// Package cypher implements the M1 language surface (spec §8.1): an
// ANTLR4-generated parser over the official openCypher grammar (grammars-v4
// mirror) lowered to a Triegraph AST, plus plan-cache normalization.
// Unsupported constructs (CASE, comprehensions, subqueries, ...) are
// rejected with a classified error rather than mis-parsed.
package cypher

// Statement is a parsed Cypher program: the M1 single-query clause
// sequence plus optional UNION branches.
type Statement struct {
	Clauses []Clause
	Unions  []Union
}

// Union is one UNION [ALL] branch: a full single-query clause list.
type Union struct {
	All     bool
	Clauses []Clause
}

// Clause is a single statement clause.
type Clause interface{ clause() }

// Match lowers MATCH / OPTIONAL MATCH (node/rel patterns, variable-length
// *a..b ranges).
type Match struct {
	Optional bool
	Patterns []Pattern
	Where    Expr // nil = no WHERE
}

// Unwind lowers UNWIND x AS v.
type Unwind struct {
	Expr Expr
	As   string
}

// Call lowers CALL proc(args...) YIELD a, b [AS alias].
//
// YIELD is REQUIRED in both forms, standalone and mid-query. openCypher makes
// it optional for a standalone call, meaning "every column"; requiring it
// means a procedure that gains a column later cannot silently widen the
// result shape of a query already in production.
type Call struct {
	// Name is the dotted procedure name, e.g. "triegraph.pagerank.global".
	Name string
	// Args are the call's arguments as written. The planner refuses any that
	// references a bound variable — every procedure here is a whole-graph
	// run, so a per-row invocation would be one cluster-wide job per row.
	Args []Expr
	// Yields name the procedure's columns, in the order written.
	Yields []YieldItem
}

// YieldItem is one yielded column, with its output name.
type YieldItem struct {
	// Name is the procedure's own column name.
	Name string
	// Alias is what the row is keyed by downstream: the AS name, or Name
	// when there was no AS. Never empty after parsing, so consumers never
	// have to decide which of the two to use.
	Alias string
}

func (*Call) clause() {}

// Create lowers CREATE pattern.
type Create struct{ Patterns []Pattern }

// Merge lowers MERGE part [ON MATCH SET ...] [ON CREATE SET ...].
type Merge struct {
	Part     PatternPart
	OnMatch  []SetItem
	OnCreate []SetItem
}

// Delete lowers DELETE / DETACH DELETE.
type Delete struct {
	Detach bool
	Exprs  []Expr
}

// Set lowers SET.
type Set struct{ Items []SetItem }

// SetKind discriminates the three SET forms (spec §8.1).
type SetKind uint8

const (
	SetProp   SetKind = iota // n.prop = expr
	SetVar                   // x = expr | x += expr
	SetLabels                // n:Label
)

// SetItem is one SET item.
type SetItem struct {
	Kind   SetKind
	Prop   *Property // SetProp
	Var    string    // SetVar, SetLabels
	Add    bool      // SetVar "+="
	Value  Expr      // SetProp, SetVar
	Labels []string  // SetLabels
}

// Remove lowers REMOVE.
type Remove struct{ Items []RemoveItem }

// RemoveKind discriminates REMOVE n.prop vs REMOVE n:Label.
type RemoveKind uint8

const (
	RemoveProp RemoveKind = iota
	RemoveLabel
)

// RemoveItem is one REMOVE item.
type RemoveItem struct {
	Kind   RemoveKind
	Prop   *Property // RemoveProp
	Var    string    // RemoveLabel
	Labels []string  // RemoveLabel
}

// Return lowers RETURN (also the projection core of WITH).
type Return struct {
	Distinct bool
	Items    []ReturnItem
	OrderBy  []SortItem
	Skip     *int64
	Lim      *int64
}

// With lowers WITH (RETURN shape plus an optional WHERE).
type With struct {
	Distinct bool
	Items    []ReturnItem
	OrderBy  []SortItem
	Skip     *int64
	Lim      *int64
	Where    Expr // nil = no WHERE
}

// ReturnItem is one projected expression, optionally aliased. The `*`
// wildcard of `RETURN *` is carried as a *Star expression, never as a nil
// Expr — there is exactly one representation for it.
type ReturnItem struct {
	Expr  Expr
	Alias string
}

// SortItem is one ORDER BY key.
type SortItem struct {
	Expr Expr
	Desc bool
}

// Pattern is one comma-separated pattern (spec §8.1).
type Pattern struct{ Parts []PatternPart }

// PatternPart is `[variable =]` followed by alternating node/rel patterns.
// len(Nodes) == len(Rels)+1 for a linear chain; Rels[i] joins Nodes[i] and
// Nodes[i+1].
type PatternPart struct {
	Variable string
	Nodes    []NodePattern
	Rels     []RelPattern
}

// NodePattern is a `(n:Label {props})` element.
type NodePattern struct {
	Variable string
	Labels   []string
	Props    map[string]Expr
}

// Direction is a relationship's traversal direction.
type Direction uint8

const (
	DirOut  Direction = iota // -[]->
	DirIn                    // <-[]-
	DirBoth                  // -[]- or <-[]->
)

// RelPattern is a `-[r:T*1..3 {props}]-` element.
type RelPattern struct {
	Variable string
	Types    []string
	Range    *PathRange // nil = single hop
	Dir      Direction
	Props    map[string]Expr
}

// PathRange holds a variable-length bound (*a..b). A nil bound means the
// default: min 1, max unbounded.
type PathRange struct {
	Min, Max *int64
}

// Expr is a value/boolean expression (spec §8.1).
type Expr interface{ expr() }

// Literal is a literal value: int64, float64, string, bool, or nil.
//
// Param is set by Normalize to the generated parameter name ($npN) this
// literal was lifted into. A planner that caches plans across queries
// differing only in their literals MUST read the value through Param
// rather than through Value — otherwise the first caller's literals are
// baked into the cached plan and every later caller gets their answers.
type Literal struct {
	Value any
	Param string
}

// Parameter is `$name`.
type Parameter struct{ Name string }

// Variable is an identifier reference.
type Variable struct{ Name string }

// Property is `base.prop`.
type Property struct {
	Base Expr
	Prop string
}

// Unary is NOT / unary + / unary -.
type Unary struct {
	Op string
	X  Expr
}

// Binary is AND / OR / XOR / + / - / * / / / % / ^.
type Binary struct {
	Op   string
	L, R Expr
}

// Comparison is = / <> / < / <= / > / >=.
type Comparison struct {
	Op   string
	L, R Expr
}

// StringExpr is STARTS WITH / ENDS WITH / CONTAINS.
type StringExpr struct {
	Op   string
	L, R Expr
}

// In is `x IN list`.
type In struct {
	X, List Expr
}

// IsNull is `x IS [NOT] NULL`.
type IsNull struct {
	X   Expr
	Not bool
}

// LabelCheck is the boolean label predicate `n:Label[:...]`.
type LabelCheck struct {
	Base   Expr
	Labels []string
}

// ListLit is a list literal `[a, b, c]`.
type ListLit struct{ Items []Expr }

// MapLit is a map literal `{k: v, ...}` (source order preserved).
type MapLit struct {
	Pairs []MapPair
}

// MapPair is one map literal entry.
type MapPair struct {
	Key string
	Val Expr
}

// Index is `base[i]`.
type Index struct {
	Base, I Expr
}

// Slice is `base[a..b]` with open ends as nil.
type Slice struct {
	Base     Expr
	From, To Expr // nil = open end
}

// FuncCall is a function/aggregate invocation (count, sum, min, max, avg, ...).
type FuncCall struct {
	Name     string
	Distinct bool
	Args     []Expr
}

// CountAll is `count(*)`.
type CountAll struct{}

// Star is the `*` projection wildcard (RETURN *).
type Star struct{}

// Marker methods take pointer receivers so that only the pointer form of
// each node satisfies Clause/Expr. With value receivers both forms satisfy
// the interface, and a consumer that type-switches on one shape silently
// ignores the other — which is how a plan-cache key can end up omitting a
// whole subtree (see Normalize).
func (*Match) clause()  {}
func (*Unwind) clause() {}
func (*Create) clause() {}
func (*Merge) clause()  {}
func (*Delete) clause() {}
func (*Set) clause()    {}
func (*Remove) clause() {}
func (*Return) clause() {}
func (*With) clause()   {}

func (*Literal) expr()    {}
func (*Parameter) expr()  {}
func (*Variable) expr()   {}
func (*Property) expr()   {}
func (*Unary) expr()      {}
func (*Binary) expr()     {}
func (*Comparison) expr() {}
func (*StringExpr) expr() {}
func (*In) expr()         {}
func (*IsNull) expr()     {}
func (*LabelCheck) expr() {}
func (*ListLit) expr()    {}
func (*MapLit) expr()     {}
func (*Index) expr()      {}
func (*Slice) expr()      {}
func (*FuncCall) expr()   {}
func (*CountAll) expr()   {}
func (*Star) expr()       {}

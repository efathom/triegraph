package plan

import (
	"fmt"
	"sort"

	"triegraph/internal/cypher"
	"triegraph/internal/exec"
)

// CreateOp writes a CREATE pattern once per input row. It keeps NAMES,
// not ids: a write clause may introduce a label, type or property nobody
// has used yet, and registering it is an effect of running the statement,
// not of planning it (a cached plan is planned once and run many times).
// Compile resolves the names through Env.Ensure.
type CreateOp struct {
	Input Node // nil: one driving row
	Nodes []CreateNodeSpec
	Rels  []CreateRelSpec
}

// CreateNodeSpec is one node of a CREATE. Bound means the variable was
// bound before this element — by an earlier clause or earlier in the same
// CREATE — and the node is referenced, not created.
type CreateNodeSpec struct {
	Var    string
	Bound  bool
	Labels []string
	Props  map[string]cypher.Expr
}

// CreateRelSpec is one relationship of a CREATE, oriented src->dst: From
// and To index Nodes.
type CreateRelSpec struct {
	Var      string
	From, To int
	Type     string
	Props    map[string]cypher.Expr
}

// EagerOp materialises its input before anything above it runs; see
// exec.Eager.
type EagerOp struct{ Input Node }

// EmptyResultOp runs a statement that ends in a write clause to the end
// and returns no rows.
type EmptyResultOp struct{ Input Node }

func (n *CreateOp) children() []Node      { return optional(n.Input) }
func (n *EagerOp) children() []Node       { return optional(n.Input) }
func (n *EmptyResultOp) children() []Node { return optional(n.Input) }

// optional is the child list of an operator whose input may be absent (a
// statement that starts with a write).
func optional(in Node) []Node {
	if in == nil {
		return nil
	}
	return []Node{in}
}

func (n *CreateOp) String() string {
	return fmt.Sprintf("Create(nodes=%d, rels=%d)", len(n.Nodes), len(n.Rels))
}
func (n *EagerOp) String() string       { return "Eager" }
func (n *EmptyResultOp) String() string { return "EmptyResult" }

// isReadingClause reports whether c reads the graph. A write after one
// needs an Eager.
func isReadingClause(c cypher.Clause) bool {
	switch c.(type) {
	case *cypher.Match, *cypher.Call, *cypher.Merge:
		return true
	}
	return false
}

// isWriteClause reports whether c writes. A statement ending in one
// returns no rows.
func isWriteClause(c cypher.Clause) bool {
	switch c.(type) {
	case *cypher.Create:
		return true
	}
	return false
}

// beforeWrite wraps a write operator's input in an Eager when it is the
// statement's first write and something before it read the graph.
func (b *builder) beforeWrite(in Node) Node {
	defer func() { b.wrote, b.unread = true, true }()
	if b.read && !b.wrote && in != nil {
		return &EagerOp{Input: in}
	}
	return in
}

// beforeRead wraps a reading clause's input in an Eager when a write came
// before it in the statement and no Eager has been placed since: the write
// finishes on every row before the read starts, and the read's scans,
// opened lazily, see all of it.
func (b *builder) beforeRead(in Node) Node {
	if !b.unread || in == nil {
		return in
	}
	b.unread = false
	return &EagerOp{Input: in}
}

// create lowers a CREATE clause.
func (b *builder) create(in Node, c *cypher.Create) (Node, error) {
	op := &CreateOp{}
	local := map[string]bool{} // variables this CREATE has bound so far
	for _, pat := range c.Patterns {
		for _, part := range pat.Parts {
			if part.Variable != "" {
				return nil, fmt.Errorf("plan: a named path in CREATE (%q) is not supported yet", part.Variable)
			}
			idx := make([]int, len(part.Nodes))
			for i, n := range part.Nodes {
				spec := CreateNodeSpec{Var: n.Variable, Labels: n.Labels, Props: n.Props}
				if n.Variable != "" && (b.bound[n.Variable] || local[n.Variable]) {
					if len(n.Labels) > 0 || len(n.Props) > 0 {
						return nil, fmt.Errorf(
							"plan: variable %q is already bound; CREATE cannot add labels or properties to it", n.Variable)
					}
					spec.Bound = true
				}
				if n.Variable != "" {
					local[n.Variable] = true
				}
				idx[i] = len(op.Nodes)
				op.Nodes = append(op.Nodes, spec)
			}
			for i, r := range part.Rels {
				switch {
				case r.Range != nil:
					return nil, fmt.Errorf("plan: CREATE cannot create a variable-length relationship")
				case len(r.Types) != 1:
					return nil, fmt.Errorf("plan: a relationship in CREATE needs exactly one type, got %d", len(r.Types))
				case r.Dir == cypher.DirBoth:
					return nil, fmt.Errorf("plan: CREATE needs a directed relationship")
				case r.Variable != "" && (b.bound[r.Variable] || local[r.Variable]):
					return nil, fmt.Errorf("plan: variable %q is already bound; CREATE makes a new relationship", r.Variable)
				}
				from, to := idx[i], idx[i+1]
				if r.Dir == cypher.DirIn {
					from, to = to, from
				}
				if r.Variable != "" {
					local[r.Variable] = true
				}
				op.Rels = append(op.Rels, CreateRelSpec{
					Var: r.Variable, From: from, To: to, Type: r.Types[0], Props: r.Props,
				})
			}
		}
	}
	for v := range local {
		b.bound[v] = true
	}
	op.Input = b.beforeWrite(in)
	return op, nil
}

// compileCreate lowers a CreateOp, registering its names.
func compileCreate(t *CreateOp, env Env) (exec.Operator, error) {
	if env.Writer == nil || env.Ensure == nil {
		return nil, fmt.Errorf("plan: CREATE needs a write transaction")
	}
	// The input first: a statement that fails to compile registers no names.
	in, err := Compile(t.Input, env)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (exec.Operator, error) {
		in.Close()
		return nil, err
	}
	pat := exec.CreatePattern{}
	for _, n := range t.Nodes {
		cn := exec.CreateNode{Var: n.Var, Bound: n.Bound}
		for _, l := range n.Labels {
			id, err := env.Ensure.EnsureLabel(l)
			if err != nil {
				return fail(err)
			}
			cn.Labels = append(cn.Labels, id)
		}
		f, err := propsFunc(n.Props, env)
		if err != nil {
			return fail(err)
		}
		cn.Props = f
		pat.Nodes = append(pat.Nodes, cn)
	}
	for _, r := range t.Rels {
		et, err := env.Ensure.EnsureEdgeType(r.Type)
		if err != nil {
			return fail(err)
		}
		f, err := propsFunc(r.Props, env)
		if err != nil {
			return fail(err)
		}
		pat.Rels = append(pat.Rels, exec.CreateRel{Var: r.Var, From: r.From, To: r.To, EType: et, Props: f})
	}
	return exec.NewCreate(in, env.Writer, pat), nil
}

// propsFunc resolves a pattern's property names now and evaluates its
// values per row.
func propsFunc(m map[string]cypher.Expr, env Env) (exec.PropsFunc, error) {
	if len(m) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ids := make([]uint16, len(keys))
	for i, k := range keys {
		id, err := env.Ensure.EnsureProp(k)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return func(row exec.Row) (map[uint16]exec.Value, error) {
		out := make(map[uint16]exec.Value, len(keys))
		for i, k := range keys {
			v, err := EvalExpr(m[k], row, env)
			if err != nil {
				return nil, err
			}
			if !v.IsNull() {
				out[ids[i]] = v
			}
		}
		return out, nil
	}, nil
}

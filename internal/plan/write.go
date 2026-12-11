package plan

import (
	"fmt"
	"slices"
	"sort"

	"triegraph/internal/catalog"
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

// SetOp applies SET items to each input row. Like CreateOp it keeps
// names; Compile resolves them.
type SetOp struct {
	Input Node
	Items []cypher.SetItem
}

// RemoveOp applies REMOVE items to each input row.
type RemoveOp struct {
	Input Node
	Items []cypher.RemoveItem
}

// DeleteOp deletes the nodes and relationships its expressions name, for
// each input row; see exec.Delete. Last marks the statement's final
// clause, whose rows nobody reads.
type DeleteOp struct {
	Input  Node
	Exprs  []cypher.Expr
	Detach bool
	Last   bool
}

func (n *CreateOp) children() []Node      { return optional(n.Input) }
func (n *SetOp) children() []Node         { return optional(n.Input) }
func (n *RemoveOp) children() []Node      { return optional(n.Input) }
func (n *DeleteOp) children() []Node      { return optional(n.Input) }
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
func (n *SetOp) String() string    { return fmt.Sprintf("Set(items=%d)", len(n.Items)) }
func (n *RemoveOp) String() string { return fmt.Sprintf("Remove(items=%d)", len(n.Items)) }
func (n *DeleteOp) String() string {
	if n.Detach {
		return fmt.Sprintf("DetachDelete(exprs=%d)", len(n.Exprs))
	}
	return fmt.Sprintf("Delete(exprs=%d)", len(n.Exprs))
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
	case *cypher.Create, *cypher.Set, *cypher.Remove, *cypher.Delete, *cypher.Merge:
		return true
	}
	return false
}

// Writes reports whether the plan writes the graph.
func Writes(n Node) bool {
	switch n.(type) {
	case nil:
		return false
	case *CreateOp, *SetOp, *RemoveOp, *DeleteOp, *MergeOp:
		return true
	}
	return slices.ContainsFunc(Children(n), Writes)
}

// eager materialises in: every read and write in it finishes before
// anything above it runs.
func (b *builder) eager(in Node) Node {
	b.read, b.unread = false, false
	b.valueRead, b.changed, b.deleted = false, false, false
	return &EagerOp{Input: in}
}

// beforeWrite wraps a write operator's input in an Eager when something in
// it reads the graph with no Eager after: a read that came after an earlier
// write counts, and so does an earlier MERGE.
func (b *builder) beforeWrite(in Node) Node {
	defer func() { b.wrote, b.unread = true, true }()
	if _, eager := in.(*EagerOp); eager {
		return in // a MERGE after a write: beforeRead placed one
	}
	if b.read && in != nil {
		return b.eager(in)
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
	return b.eager(in)
}

// betweenClauses wraps c's input in an Eager when c must find the clauses
// before it finished on every row, and no Eager has seen to it. Rows run
// one at a time otherwise, each through every clause, so with one node in
// several rows c would see only some rows' writes:
//
//   - c reads property or label values, or overwrites them, after a clause
//     that changed some;
//   - c changes values after a clause that read some;
//   - c deletes what an earlier clause may still connect to, or creates
//     after a DELETE, which may name what it connects to.
//
// beforeRead and beforeWrite place the Eagers between scans and writes.
func (b *builder) betweenClauses(in Node, c cypher.Clause) Node {
	if in == nil {
		return in
	}
	changes := changesValues(c)
	need := b.changed && (changes || readsValues(c)) || b.valueRead && changes
	switch c.(type) {
	case *cypher.Delete:
		need = need || b.unread
	case *cypher.Create:
		need = need || b.deleted
	}
	if !need {
		return in
	}
	return b.eager(in)
}

// afterClause records what c did for the betweenClauses of later ones.
func (b *builder) afterClause(c cypher.Clause) {
	b.valueRead = b.valueRead || readsValues(c)
	b.changed = b.changed || changesValues(c)
	if _, ok := c.(*cypher.Delete); ok {
		b.deleted = true
	}
}

// changesValues reports whether c can change the properties or labels of
// something that is there already. CREATE and MERGE's create cannot.
func changesValues(c cypher.Clause) bool {
	switch t := c.(type) {
	case *cypher.Set, *cypher.Remove, *cypher.Delete:
		return true
	case *cypher.Merge:
		return len(t.OnMatch) > 0 || len(t.OnCreate) > 0
	}
	return false
}

// readsValues reports whether an expression of c reads a property or a
// label.
func readsValues(c cypher.Clause) bool {
	reads := false
	expr := func(e cypher.Expr) {
		walkExpr(e, func(x cypher.Expr) {
			switch x.(type) {
			case *cypher.Property, *cypher.LabelCheck:
				reads = true
			}
		})
	}
	props := func(m map[string]cypher.Expr) {
		for _, e := range m {
			expr(e)
		}
	}
	part := func(p cypher.PatternPart) {
		for _, n := range p.Nodes {
			props(n.Props)
		}
		for _, r := range p.Rels {
			props(r.Props)
		}
	}
	items := func(its []cypher.SetItem) {
		for _, it := range its {
			expr(it.Value)
		}
	}
	project := func(its []cypher.ReturnItem, order []cypher.SortItem) {
		for _, it := range its {
			expr(it.Expr)
		}
		for _, o := range order {
			expr(o.Expr)
		}
	}
	switch t := c.(type) {
	case *cypher.Create:
		for _, p := range t.Patterns {
			for _, pt := range p.Parts {
				part(pt)
			}
		}
	case *cypher.Merge:
		part(t.Part)
		items(t.OnMatch)
		items(t.OnCreate)
	case *cypher.Set:
		items(t.Items)
	case *cypher.Delete:
		for _, e := range t.Exprs {
			expr(e)
		}
	case *cypher.Unwind:
		expr(t.Expr)
	case *cypher.With:
		project(t.Items, t.OrderBy)
		expr(t.Where)
	case *cypher.Return:
		project(t.Items, t.OrderBy)
	}
	return reads // MATCH and CALL are reading clauses; see beforeRead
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
					b.rels[r.Variable] = true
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
		return nil, fmt.Errorf("plan: CREATE needs a write transaction: %w", exec.ErrReadOnly)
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
			v, err := writeValue(m[k], row, env)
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

// writeVar checks the variable a SET or REMOVE item writes: bound, and,
// for a label item, not a relationship.
func (b *builder) writeVar(clause, v string, labels bool) error {
	switch {
	case !b.bound[v]:
		return fmt.Errorf("plan: %s: variable %q is not defined", clause, v)
	case labels && b.rels[v]:
		return fmt.Errorf("plan: %s: %q is a relationship; labels belong to nodes (a relationship has a type)", clause, v)
	}
	return nil
}

// propVar is the variable a property item writes, `v` in `v.p`.
func propVar(clause string, p *cypher.Property) (string, error) {
	v, ok := p.Base.(*cypher.Variable)
	if !ok {
		return "", fmt.Errorf("plan: %s needs a variable's property, got %s", clause, exprName(p.Base, 0))
	}
	return v.Name, nil
}

// set lowers a SET clause.
func (b *builder) set(in Node, c *cypher.Set) (Node, error) {
	if err := b.checkSetItems("SET", c.Items); err != nil {
		return nil, err
	}
	return &SetOp{Input: b.beforeWrite(in), Items: c.Items}, nil
}

// checkSetItems checks the items of a SET, or of a MERGE's ON MATCH SET
// or ON CREATE SET.
func (b *builder) checkSetItems(clause string, items []cypher.SetItem) error {
	for _, it := range items {
		v := it.Var
		if it.Kind == cypher.SetProp {
			var err error
			if v, err = propVar(clause, it.Prop); err != nil {
				return err
			}
		}
		if err := b.writeVar(clause, v, it.Kind == cypher.SetLabels); err != nil {
			return err
		}
		if it.Kind == cypher.SetVar {
			switch it.Value.(type) {
			case *cypher.MapLit, *cypher.Parameter:
			default:
				return fmt.Errorf(
					"plan: %s %s = %s is not supported yet; use a map literal or a map parameter", clause, v, exprName(it.Value, 0))
			}
		}
	}
	return nil
}

// remove lowers a REMOVE clause.
func (b *builder) remove(in Node, c *cypher.Remove) (Node, error) {
	for _, it := range c.Items {
		v := it.Var
		if it.Kind == cypher.RemoveProp {
			var err error
			if v, err = propVar("REMOVE", it.Prop); err != nil {
				return nil, err
			}
		}
		if err := b.writeVar("REMOVE", v, it.Kind == cypher.RemoveLabel); err != nil {
			return nil, err
		}
	}
	return &RemoveOp{Input: b.beforeWrite(in), Items: c.Items}, nil
}

// delete lowers DELETE and DETACH DELETE.
func (b *builder) delete(in Node, c *cypher.Delete) (Node, error) {
	for _, e := range c.Exprs {
		if v, ok := e.(*cypher.Variable); ok && !b.bound[v.Name] {
			return nil, fmt.Errorf("plan: DELETE: variable %q is not defined", v.Name)
		}
	}
	return &DeleteOp{Input: b.beforeWrite(in), Exprs: c.Exprs, Detach: c.Detach}, nil
}

// writeInput compiles a write clause's input, refusing a read-only
// execution.
func writeInput(clause string, in Node, env Env) (exec.Operator, error) {
	if env.Writer == nil || env.Ensure == nil {
		return nil, fmt.Errorf("plan: %s needs a write transaction: %w", clause, exec.ErrReadOnly)
	}
	return Compile(in, env)
}

// compileSet lowers a SetOp, registering the names it writes.
func compileSet(t *SetOp, env Env) (exec.Operator, error) {
	in, err := writeInput("SET", t.Input, env)
	if err != nil {
		return nil, err
	}
	items, err := setItems(t.Items, env)
	if err != nil {
		in.Close()
		return nil, err
	}
	lister, _ := env.Props.(exec.PropertyLister)
	return exec.NewSet(in, env.Writer, lister, items), nil
}

// setItems resolves SET items, registering the names they write.
func setItems(src []cypher.SetItem, env Env) ([]exec.SetItem, error) {
	fail := func(err error) ([]exec.SetItem, error) { return nil, err }
	items := make([]exec.SetItem, 0, len(src))
	for _, it := range src {
		switch it.Kind {
		case cypher.SetProp:
			id, err := env.Ensure.EnsureProp(it.Prop.Prop)
			if err != nil {
				return fail(err)
			}
			v, _ := propVar("SET", it.Prop)
			val := it.Value
			items = append(items, exec.SetItem{Kind: exec.SetProperty, Var: v, Prop: id,
				Value: func(r exec.Row) (exec.Value, error) { return writeValue(val, r, env) }})
		case cypher.SetVar:
			m, err := setMapFunc(it.Var, it.Value, env)
			if err != nil {
				return fail(err)
			}
			kind := exec.ReplaceProperties
			if it.Add {
				kind = exec.MergeProperties
			}
			items = append(items, exec.SetItem{Kind: kind, Var: it.Var, Map: m})
		case cypher.SetLabels:
			ids := make([]uint16, 0, len(it.Labels))
			for _, l := range it.Labels {
				id, err := env.Ensure.EnsureLabel(l)
				if err != nil {
					return fail(err)
				}
				ids = append(ids, id)
			}
			items = append(items, exec.SetItem{Kind: exec.AddLabels, Var: it.Var, Labels: ids})
		}
	}
	return items, nil
}

// setMapFunc evaluates the map of `SET v = map` / `SET v += map` per row,
// keeping nulls (they remove). A literal's names are registered now; a
// parameter's are known only when it runs.
func setMapFunc(v string, e cypher.Expr, env Env) (exec.PropsFunc, error) {
	switch t := e.(type) {
	case *cypher.MapLit:
		ids := make([]uint16, len(t.Pairs))
		for i, p := range t.Pairs {
			id, err := env.Ensure.EnsureProp(p.Key)
			if err != nil {
				return nil, err
			}
			ids[i] = id
		}
		return func(row exec.Row) (map[uint16]exec.Value, error) {
			out := make(map[uint16]exec.Value, len(ids))
			for i, p := range t.Pairs {
				val, err := writeValue(p.Val, row, env)
				if err != nil {
					return nil, err
				}
				out[ids[i]] = val
			}
			return out, nil
		}, nil
	case *cypher.Parameter:
		return func(exec.Row) (map[uint16]exec.Value, error) {
			raw, ok := env.Params[t.Name].(map[string]any)
			if !ok {
				return nil, fmt.Errorf("exec: SET %s = $%s: parameter is %T, want a map", v, t.Name, env.Params[t.Name])
			}
			keys := make([]string, 0, len(raw))
			for k := range raw {
				keys = append(keys, k)
			}
			sort.Strings(keys) // new names get their ids in the same order every run
			out := make(map[uint16]exec.Value, len(raw))
			for _, k := range keys {
				x := raw[k]
				val := literalValue(x)
				if val.IsNull() && x != nil {
					return nil, fmt.Errorf("exec: SET %s = $%s: property %q is a %T, which cannot be stored", v, t.Name, k, x)
				}
				id, err := env.Ensure.EnsureProp(k)
				if err != nil {
					return nil, err
				}
				out[id] = val
			}
			return out, nil
		}, nil
	}
	return nil, fmt.Errorf("plan: SET %s = %s is not supported yet; use a map literal or a map parameter", v, exprName(e, 0))
}

// compileRemove lowers a RemoveOp. Names no graph has used are nothing to
// remove, so they are looked up, not registered.
func compileRemove(t *RemoveOp, env Env) (exec.Operator, error) {
	in, err := writeInput("REMOVE", t.Input, env)
	if err != nil {
		return nil, err
	}
	items := make([]exec.RemoveItem, 0, len(t.Items))
	for _, it := range t.Items {
		switch it.Kind {
		case cypher.RemoveProp:
			v, _ := propVar("REMOVE", it.Prop)
			item := exec.RemoveItem{Kind: exec.RemoveProperty, Var: v}
			if id, ok := env.Cat.PropID(it.Prop.Prop); ok {
				item.Prop = id
			} else {
				// Not registered yet; an earlier clause of this statement
				// may register it as it runs, so look again then.
				name := it.Prop.Prop
				item.Resolve = func() (uint16, bool, error) {
					id, ok := env.Cat.PropID(name)
					if !ok {
						return 0, false, catalogErr(env.Cat)
					}
					return id, true, nil
				}
			}
			items = append(items, item)
		case cypher.RemoveLabel:
			var ids []uint16
			for _, l := range it.Labels {
				if id, ok := env.Cat.LabelID(l); ok {
					ids = append(ids, id)
				}
			}
			items = append(items, exec.RemoveItem{Kind: exec.RemoveLabels, Var: it.Var, Labels: ids})
		}
	}
	if err := catalogErr(env.Cat); err != nil {
		in.Close()
		return nil, err // "unknown" would be a guess
	}
	return exec.NewRemove(in, env.Writer, items), nil
}

// compileDelete lowers a DeleteOp.
func compileDelete(t *DeleteOp, env Env) (exec.Operator, error) {
	in, err := writeInput("DELETE", t.Input, env)
	if err != nil {
		return nil, err
	}
	exprs := make([]exec.ValueFunc, len(t.Exprs))
	for i, e := range t.Exprs {
		exprs[i] = func(r exec.Row) (exec.Value, error) { return EvalExpr(e, r, env) }
	}
	return exec.NewDelete(in, env.Writer, exprs, t.Detach, !t.Last), nil
}

// writeValue evaluates a value a write stores. A parameter the engine has
// no value for (a list, a map, an int32...) is refused: evaluated as a
// read it is null, and stored it would silently remove the property.
func writeValue(e cypher.Expr, row exec.Row, env Env) (exec.Value, error) {
	v, err := EvalExpr(e, row, env)
	if err != nil || !v.IsNull() {
		return v, err
	}
	name := ""
	switch t := e.(type) {
	case *cypher.Parameter:
		name = t.Name
	case *cypher.Literal:
		name = t.Param
	}
	if raw, ok := env.Params[name]; ok && name != "" && raw != nil {
		return exec.Null(), fmt.Errorf("exec: parameter $%s is a %T, which cannot be stored as a property", name, raw)
	}
	return v, nil
}

// compileMerge lowers a MergeOp, registering its names: a MERGE that
// does not match creates what it names, and a name nobody has used
// cannot match anything anyway.
func compileMerge(t *MergeOp, env Env) (exec.Operator, error) {
	in, err := writeInput("MERGE", t.Input, env)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (exec.Operator, error) {
		in.Close()
		return nil, err
	}
	reads := exec.MergeReads{Vertices: env.Vertices, Labels: env.Labels, Props: env.Props, Edges: env.Edges}
	if reads.Vertices == nil {
		// Single-partition: the transaction's own partition, through
		// its buffer. A partitioned graph read-only has no write
		// transaction to read, and writeInput refused it already.
		if env.Txn == nil || env.Scan != nil || env.Remote != nil {
			return fail(fmt.Errorf("plan: MERGE needs a write transaction that can read every partition"))
		}
		reads.Vertices = exec.NewKVVertexFinder(env.Txn, env.PID)
		reads.Edges = exec.NewKVEdgeSource(env.Txn, env.PID)
	}
	pat := exec.MergePattern{}
	for _, n := range t.Nodes {
		mn := exec.MergeNode{Var: n.Var, Bound: n.Bound}
		for _, l := range n.Labels {
			id, err := env.Ensure.EnsureLabel(l)
			if err != nil {
				return fail(err)
			}
			mn.Labels = append(mn.Labels, id)
		}
		f, err := mergePropsFunc(n.Props, env, &pat)
		if err != nil {
			return fail(err)
		}
		mn.Props = f
		pat.Nodes = append(pat.Nodes, mn)
	}
	if r := t.Rel; r != nil {
		et, err := env.Ensure.EnsureEdgeType(r.Type)
		if err != nil {
			return fail(err)
		}
		f, err := mergePropsFunc(r.Props, env, nil)
		if err != nil {
			return fail(err)
		}
		dir := exec.ExpandOut
		switch r.Dir {
		case cypher.DirIn:
			dir = exec.ExpandIn
		case cypher.DirBoth:
			dir = exec.ExpandBoth
		}
		pat.Rel = &exec.MergeRel{Var: r.Var, EType: et, Dir: dir, Loop: r.Loop, Props: f}
	}
	onMatch, err := setItems(t.OnMatch, env)
	if err != nil {
		return fail(err)
	}
	onCreate, err := setItems(t.OnCreate, env)
	if err != nil {
		return fail(err)
	}
	if err := reads.Check(pat, onMatch, onCreate); err != nil {
		return fail(err)
	}
	return exec.NewMerge(in, env.Writer, reads, pat, onMatch, onCreate), nil
}

// mergePropsFunc resolves a MERGE element's property names now and
// evaluates its values per row. A null value is refused, as in Neo4j: a
// pattern cannot match on null, and creating it would drop the property.
// When pat is set and the map names the external-id property, pat
// records that property's id for the ext-id lookup.
func mergePropsFunc(m map[string]cypher.Expr, env Env, pat *exec.MergePattern) (exec.PropsFunc, error) {
	if len(m) == 0 {
		return nil, nil
	}
	keys := sortedKeys(m)
	ids := make([]uint16, len(keys))
	for i, k := range keys {
		id, err := env.Ensure.EnsureProp(k)
		if err != nil {
			return nil, err
		}
		ids[i] = id
		if pat != nil && k == catalog.ExternalIDProp {
			pat.ExtIDProp, pat.HasExtID = id, true
		}
	}
	return func(row exec.Row) (map[uint16]exec.Value, error) {
		out := make(map[uint16]exec.Value, len(keys))
		for i, k := range keys {
			v, err := writeValue(m[k], row, env)
			if err != nil {
				return nil, err
			}
			if v.IsNull() {
				return nil, fmt.Errorf("exec: MERGE: cannot merge using a null property value for %q", k)
			}
			out[ids[i]] = v
		}
		return out, nil
	}, nil
}

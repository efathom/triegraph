package exec

import (
	"errors"
	"fmt"
	"slices"
)

// TxWriter is the write seam of a transaction. It is vid-addressed: the
// implementation (the single-node LocalTx, the cluster transaction) routes
// each write to the partition that owns the row and buffers it until
// commit. Reads made by the same transaction see what it has written.
type TxWriter interface {
	// CreateVertex makes a new vertex and returns its id. Null properties
	// are not stored.
	CreateVertex(labels []uint16, props map[uint16]Value) (uint64, error)
	// SetProp sets one property; a Null value removes it.
	SetProp(vid uint64, prop uint16, v Value) error
	RemoveProp(vid uint64, prop uint16) error
	AddLabels(vid uint64, labels []uint16) error
	RemoveLabels(vid uint64, labels []uint16) error
	// CreateEdge makes a new edge src->dst and returns its identity.
	CreateEdge(src, dst uint64, etype uint16, props map[uint16]Value) (EdgeRef, error)
	DeleteEdge(e EdgeRef) error
	// SetEdgeProp sets one property of an edge; a Null value removes it.
	// The edge must exist, and still exist at commit.
	SetEdgeProp(e EdgeRef, prop uint16, v Value) error
	RemoveEdgeProp(e EdgeRef, prop uint16) error
	// DeleteVertex removes a vertex. With edges and !detach it fails with
	// ErrVertexHasEdges and removes nothing; with detach it removes both
	// halves of every edge first.
	DeleteVertex(vid uint64, detach bool) error
}

// NameEnsurer registers labels, relationship types and property names,
// returning their ids. Write clauses resolve names through it, so a name
// first seen in a CREATE is registered rather than refused; catalog.KV
// implements it.
type NameEnsurer interface {
	EnsureLabel(name string) (uint16, error)
	EnsureEdgeType(name string) (uint16, error)
	EnsureProp(name string) (uint16, error)
}

var (
	// ErrConflict is a write-write conflict: another transaction committed
	// a key this one wrote (or depends on) after this one began. The
	// transaction did not commit; running it again from a new start may
	// succeed.
	ErrConflict = errors.New("exec: transaction conflict")
	// ErrVertexHasEdges refuses a plain DELETE of a vertex that still has
	// relationships, as Neo4j does; DETACH DELETE removes them.
	ErrVertexHasEdges = errors.New("exec: cannot delete a node that still has relationships; use DETACH DELETE")
	// ErrNoVertex is a write to a vertex that does not exist (any more) in
	// the transaction's view.
	ErrNoVertex = errors.New("exec: no such node")
	// ErrNoEdge is a write to a relationship that does not exist (any
	// more) in the transaction's view.
	ErrNoEdge = errors.New("exec: no such relationship")
	// ErrCommitUnknown is a commit whose outcome is not known: it was
	// still deciding when it was cut off, and it may have committed. It
	// is neither a success nor a failure to retry blindly; the client must
	// check.
	ErrCommitUnknown = errors.New("exec: the transaction's commit outcome is unknown")
	// ErrTransient is a transaction that failed for a reason that is no
	// conflict and no fault of its own -- a read refused as below a
	// node's discard point, a commit aborted by a transport failure --
	// and that committed nothing. Running it again from a new start may
	// succeed.
	ErrTransient = errors.New("exec: transient failure; the transaction can be retried")
	// ErrTxnTooLarge is a transaction whose writes to one partition pass
	// the size one commit can carry. Retrying it cannot succeed; split it.
	ErrTxnTooLarge = errors.New("exec: the transaction is too large to commit; split it into smaller transactions")
	// ErrReadOnly is a write statement in a read-only execution: a
	// read-only transaction, or a query run outside any transaction.
	ErrReadOnly = errors.New("exec: a write in a read-only transaction")
	// ErrWritesUnsupported is a write statement on a store that cannot
	// take Cypher writes: one not in Badger's managed mode (the
	// managed_store setting), which has no timestamps to commit at.
	ErrWritesUnsupported = errors.New("exec: Cypher writes need a managed store (managed_store)")
)

// PropsFunc evaluates a pattern element's property map against a row.
type PropsFunc func(Row) (map[uint16]Value, error)

// CreateNode is one node of a CREATE pattern. Bound nodes are taken from
// the row (an earlier clause, or an earlier element of the same pattern);
// the rest are created.
type CreateNode struct {
	Var    string // "" for an anonymous node
	Bound  bool
	Labels []uint16
	Props  PropsFunc // nil: no properties
}

// CreateRel is one relationship of a CREATE pattern, oriented src->dst
// already: From and To index CreatePattern.Nodes.
type CreateRel struct {
	Var      string
	From, To int
	EType    uint16
	Props    PropsFunc
}

// CreatePattern is a resolved CREATE: names are ids, property maps are
// evaluators. Nodes come in the order they are created.
type CreatePattern struct {
	Nodes []CreateNode
	Rels  []CreateRel
}

// Create writes its pattern once per input row and passes the row on with
// the pattern's variables bound to what it created.
type Create struct {
	child   Operator
	w       TxWriter
	pattern CreatePattern
	row     Row
	err     error
}

func NewCreate(child Operator, w TxWriter, pattern CreatePattern) *Create {
	return &Create{child: child, w: w, pattern: pattern}
}

func (c *Create) Next() bool {
	if c.err != nil || !c.child.Next() {
		return false
	}
	row := c.child.Row().clone()
	if err := c.apply(row); err != nil {
		c.err = err
		return false
	}
	c.row = row
	return true
}

func (c *Create) apply(row Row) error {
	vids := make([]uint64, len(c.pattern.Nodes))
	for i, n := range c.pattern.Nodes {
		if n.Bound {
			vid, ok := row[n.Var].AsVID()
			if !ok {
				return fmt.Errorf("exec: CREATE: %q is not a node (%v)", n.Var, row[n.Var])
			}
			vids[i] = vid
			continue
		}
		props, err := evalProps(n.Props, row)
		if err != nil {
			return err
		}
		vid, err := c.w.CreateVertex(n.Labels, props)
		if err != nil {
			return err
		}
		vids[i] = vid
		if n.Var != "" {
			row[n.Var] = VID(vid)
		}
	}
	for _, r := range c.pattern.Rels {
		props, err := evalProps(r.Props, row)
		if err != nil {
			return err
		}
		e, err := c.w.CreateEdge(vids[r.From], vids[r.To], r.EType, props)
		if err != nil {
			return err
		}
		if r.Var != "" {
			row[r.Var] = Edge(e)
		}
	}
	return nil
}

func evalProps(f PropsFunc, row Row) (map[uint16]Value, error) {
	if f == nil {
		return nil, nil
	}
	return f(row)
}

func (c *Create) Row() Row { return c.row }
func (c *Create) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.child.Err()
}
func (c *Create) Close() { c.child.Close() }

// Eager materialises its input on the first Next, before handing any row
// on (Neo4j's Eager). Placed under a write that follows a read, it makes
// the read finish before the write starts, so a statement never re-reads
// its own writes mid-scan: `MATCH (n:L) CREATE (:L)` cannot loop.
type Eager struct {
	child Operator
	rows  []Row
	pos   int
	done  bool
	row   Row
	err   error
}

func NewEager(child Operator) Operator { return &Eager{child: child} }

func (e *Eager) Next() bool {
	if !e.done {
		e.done = true
		for e.child.Next() {
			e.rows = append(e.rows, e.child.Row().clone())
		}
		if err := e.child.Err(); err != nil {
			e.err = err
		}
	}
	if e.err != nil || e.pos >= len(e.rows) {
		return false
	}
	e.row = e.rows[e.pos]
	e.rows[e.pos] = nil
	e.pos++
	return true
}

func (e *Eager) Row() Row   { return e.row }
func (e *Eager) Err() error { return e.err }
func (e *Eager) Close()     { e.child.Close() }

// Drain runs its input to the end on the first Next and yields nothing: a
// statement that ends in a write clause returns no rows, but every row
// above the write must still be pulled for the write to happen.
type Drain struct {
	child Operator
	done  bool
	err   error
}

func NewDrain(child Operator) Operator { return &Drain{child: child} }

func (d *Drain) Next() bool {
	if !d.done {
		d.done = true
		for d.child.Next() {
		}
		d.err = d.child.Err()
	}
	return false
}

func (d *Drain) Row() Row   { return nil }
func (d *Drain) Err() error { return d.err }
func (d *Drain) Close()     { d.child.Close() }

// ValueFunc evaluates an expression against a row.
type ValueFunc func(Row) (Value, error)

// PropertyLister lists every property of a vertex or an edge, as the
// transaction sees it; `SET x = map` removes the ones the map leaves out.
type PropertyLister interface {
	VertexProps(vid uint64) (map[uint16]Value, error)
	EdgeProps(e EdgeRef) (map[uint16]Value, error)
}

// SetKind discriminates the SET forms.
type SetKind uint8

const (
	SetProperty       SetKind = iota // x.p = v
	ReplaceProperties                // x = map: properties not in the map are removed
	MergeProperties                  // x += map
	AddLabels                        // n:L
)

// SetItem is one resolved SET item: names are ids, values evaluators. In
// a map, a Null value removes the property (Neo4j semantics), so a Map
// evaluator keeps nulls.
type SetItem struct {
	Kind   SetKind
	Var    string
	Prop   uint16    // SetProperty
	Value  ValueFunc // SetProperty
	Map    PropsFunc // ReplaceProperties, MergeProperties
	Labels []uint16  // AddLabels
}

// RemoveKind discriminates the REMOVE forms.
type RemoveKind uint8

const (
	RemoveProperty RemoveKind = iota // REMOVE x.p
	RemoveLabels                     // REMOVE n:L
)

// RemoveItem is one resolved REMOVE item. Resolve, when set, names the
// property at run time instead of Prop: the name was not registered when
// the statement compiled, but an earlier clause may register it as it
// runs (`SET n += $m REMOVE n.fresh`). Not found: nothing to remove.
type RemoveItem struct {
	Kind    RemoveKind
	Var     string
	Prop    uint16
	Resolve func() (uint16, bool, error)
	Labels  []uint16
}

// writeTarget is what a SET or REMOVE item writes: a node or a
// relationship from the row. A null target (an absent optional binding)
// is skipped, as in Neo4j.
type writeTarget struct {
	vid    uint64
	edge   EdgeRef
	isEdge bool
}

func targetOf(clause, v string, row Row) (writeTarget, bool, error) {
	val := row[v]
	if val.IsNull() {
		return writeTarget{}, false, nil
	}
	if e, ok := val.AsEdge(); ok {
		return writeTarget{edge: e, isEdge: true}, true, nil
	}
	vid, ok := val.AsVID()
	if !ok {
		return writeTarget{}, false, fmt.Errorf("exec: %s: %q is not a node or a relationship (%v)", clause, v, val)
	}
	return writeTarget{vid: vid}, true, nil
}

// errRelLabels refuses a label written to a relationship.
func errRelLabels(clause, v string) error {
	return fmt.Errorf("exec: %s: %q is a relationship; labels belong to nodes (a relationship has a type)", clause, v)
}

func (t writeTarget) setProp(w TxWriter, prop uint16, v Value) error {
	if t.isEdge {
		return w.SetEdgeProp(t.edge, prop, v)
	}
	return w.SetProp(t.vid, prop, v)
}

func (t writeTarget) removeProp(w TxWriter, prop uint16) error {
	if t.isEdge {
		return w.RemoveEdgeProp(t.edge, prop)
	}
	return w.RemoveProp(t.vid, prop)
}

func (t writeTarget) props(l PropertyLister) (map[uint16]Value, error) {
	if t.isEdge {
		return l.EdgeProps(t.edge)
	}
	return l.VertexProps(t.vid)
}

// Set applies its items, in order, to each input row and passes the row on.
type Set struct {
	child Operator
	w     TxWriter
	props PropertyLister
	items []SetItem
	row   Row
	err   error
}

// NewSet builds a SET. props lists a node's or relationship's properties
// for `x = map`; it may be nil when no item replaces properties.
func NewSet(child Operator, w TxWriter, props PropertyLister, items []SetItem) *Set {
	return &Set{child: child, w: w, props: props, items: items}
}

func (s *Set) Next() bool {
	if s.err != nil || !s.child.Next() {
		return false
	}
	row := s.child.Row()
	for _, it := range s.items {
		if err := s.apply(it, row); err != nil {
			s.err = err
			return false
		}
	}
	s.row = row
	return true
}

func (s *Set) apply(it SetItem, row Row) error {
	tg, ok, err := targetOf("SET", it.Var, row)
	if err != nil || !ok {
		return err
	}
	switch it.Kind {
	case SetProperty:
		v, err := it.Value(row)
		if err != nil {
			return err
		}
		return tg.setProp(s.w, it.Prop, v) // Null removes
	case AddLabels:
		if tg.isEdge {
			return errRelLabels("SET", it.Var)
		}
		return s.w.AddLabels(tg.vid, it.Labels)
	}
	m, err := evalProps(it.Map, row)
	if err != nil {
		return err
	}
	if it.Kind == ReplaceProperties {
		if s.props == nil {
			return fmt.Errorf("exec: SET %s = map: the properties cannot be listed here", it.Var)
		}
		cur, err := tg.props(s.props)
		if err != nil {
			return err
		}
		for _, p := range sortedProps(cur) {
			if _, kept := m[p]; !kept {
				if err := tg.removeProp(s.w, p); err != nil {
					return err
				}
			}
		}
	}
	for _, p := range sortedProps(m) {
		if err := tg.setProp(s.w, p, m[p]); err != nil {
			return err
		}
	}
	return nil
}

// sortedProps orders a property map's ids, so a statement writes in the
// same order every run.
func sortedProps(m map[uint16]Value) []uint16 {
	out := make([]uint16, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func (s *Set) Row() Row { return s.row }
func (s *Set) Err() error {
	if s.err != nil {
		return s.err
	}
	return s.child.Err()
}
func (s *Set) Close() { s.child.Close() }

// Remove applies its items, in order, to each input row and passes the
// row on.
type Remove struct {
	child Operator
	w     TxWriter
	items []RemoveItem
	row   Row
	err   error
}

func NewRemove(child Operator, w TxWriter, items []RemoveItem) *Remove {
	return &Remove{child: child, w: w, items: items}
}

func (r *Remove) Next() bool {
	if r.err != nil || !r.child.Next() {
		return false
	}
	row := r.child.Row()
	for _, it := range r.items {
		if err := r.apply(it, row); err != nil {
			r.err = err
			return false
		}
	}
	r.row = row
	return true
}

func (r *Remove) apply(it RemoveItem, row Row) error {
	tg, ok, err := targetOf("REMOVE", it.Var, row)
	if err != nil || !ok {
		return err
	}
	if it.Kind == RemoveLabels {
		if tg.isEdge {
			return errRelLabels("REMOVE", it.Var)
		}
		if len(it.Labels) == 0 {
			return nil
		}
		return r.w.RemoveLabels(tg.vid, it.Labels)
	}
	prop := it.Prop
	if it.Resolve != nil {
		id, found, err := it.Resolve()
		if err != nil || !found {
			return err
		}
		prop = id
	}
	return tg.removeProp(r.w, prop)
}

func (r *Remove) Row() Row { return r.row }
func (r *Remove) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.child.Err()
}
func (r *Remove) Close() { r.child.Close() }

// Delete removes the nodes and relationships its expressions name, for
// every input row.
//
// It runs its whole input before handing on a row: a plain DELETE of a
// node is checked for relationships once the clause is done with every
// row, as Neo4j checks it when the statement is done, so the idiom
// `MATCH (n)-[r]->() DELETE r, n` works for a node with several
// relationships. Relationships and DETACH deletes happen row by row.
//
// With passRows unset (nothing above reads its rows: the statement ends
// here) it keeps no row and yields none.
type Delete struct {
	child    Operator
	w        TxWriter
	exprs    []ValueFunc
	detach   bool
	passRows bool
	rows     []Row
	pos      int
	done     bool
	row      Row
	err      error
}

func NewDelete(child Operator, w TxWriter, exprs []ValueFunc, detach, passRows bool) *Delete {
	return &Delete{child: child, w: w, exprs: exprs, detach: detach, passRows: passRows}
}

func (d *Delete) Next() bool {
	if !d.done {
		d.done = true
		d.err = d.run()
	}
	if d.err != nil || d.pos >= len(d.rows) {
		return false
	}
	d.row = d.rows[d.pos]
	d.rows[d.pos] = nil
	d.pos++
	return true
}

func (d *Delete) run() error {
	var vertices []uint64 // plain deletes, made when every row is seen
	for d.child.Next() {
		row := d.child.Row()
		for _, e := range d.exprs {
			v, err := e(row)
			if err != nil {
				return err
			}
			if v.IsNull() {
				continue
			}
			if edge, ok := v.AsEdge(); ok {
				if err := d.w.DeleteEdge(edge); err != nil {
					return err
				}
				continue
			}
			vid, ok := v.AsVID()
			if !ok {
				return fmt.Errorf("exec: DELETE expects a node or a relationship, got %v", v)
			}
			if d.detach {
				if err := d.w.DeleteVertex(vid, true); err != nil {
					return err
				}
				continue
			}
			vertices = append(vertices, vid)
		}
		if d.passRows {
			d.rows = append(d.rows, row.clone())
		}
	}
	if err := d.child.Err(); err != nil {
		return err
	}
	for _, vid := range vertices {
		if err := d.w.DeleteVertex(vid, false); err != nil {
			return err
		}
	}
	return nil
}

func (d *Delete) Row() Row   { return d.row }
func (d *Delete) Err() error { return d.err }
func (d *Delete) Close()     { d.child.Close() }

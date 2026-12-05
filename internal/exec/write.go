package exec

import (
	"errors"
	"fmt"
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

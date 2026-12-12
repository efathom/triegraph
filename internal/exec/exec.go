// Package exec implements the physical operator DAG (spec §8.5): a
// pull-based (volcano) pipeline over cursor sources, with LTJ intersection
// as a first-class operator. v1 is tuple-at-a-time; factorized vectors
// land in M2 behind the same interface.
package exec

import (
	"fmt"

	"triegraph/internal/index"
)

// Row is one result tuple: variable name -> bound value. Vertex bindings
// carry Kind KindVID; projections of properties carry their own type.
//
// Reading an unbound variable yields the zero Value, which is null — see
// the Kind doc comment. Nothing in the engine may rely on a missing key
// being distinguishable from an explicit null.
type Row map[string]Value

// Operator is the volcano contract: Next/Row/Err/Close.
//
// Next reports only whether another row is available; a false return is
// ambiguous on its own, because an operator that fails mid-stream also has
// no next row. Err disambiguates the two, and every operator forwards its
// child's error, so a failure anywhere in the pipeline is visible at the
// root. A consumer that materializes with `for op.Next()` MUST check Err
// afterwards — otherwise a failed write returns a silently truncated
// result set.
type Operator interface {
	// Next advances to the next result row; false when exhausted OR when
	// the operator (or one of its children) has failed — see Err.
	Next() bool
	// Row returns the current row (valid after Next() == true).
	Row() Row
	// Err reports the first error that stopped this operator or any of its
	// children; nil if the pipeline ran to completion.
	Err() error
	// Close releases all resources (cursors, transactions). Idempotent.
	Close()
}

// CursorSource opens per-vertex adjacency cursors at the query's snapshot
// timestamp. Production implementation: kv.Store.NewAdjCursor per
// (partition, vid, etype) with replica-directory routing (spec §8.6).
//
// Ownership: the operator that calls Out/In owns the returned cursor and
// Closes it — when it is exhausted, and again on the operator's own Close
// so that an early stop (LIMIT) does not leak.
type CursorSource interface {
	// Out returns a cursor over sorted out-neighbors of vid.
	Out(vid uint64) index.Cursor
	// In returns a cursor over sorted in-neighbors of vid.
	In(vid uint64) index.Cursor
}

// VertexScan binds `bind` to each vid in turn (anchor scan; production:
// label/property index scan, spec §8.5 ScanAll{ByLabel,ByLabelProp}).
type VertexScan struct {
	bind string
	vids []uint64
	pos  int
	row  Row
}

func NewVertexScan(bind string, vids []uint64) *VertexScan {
	return &VertexScan{bind: bind, vids: vids}
}

func (s *VertexScan) Next() bool {
	if s.pos >= len(s.vids) {
		return false
	}
	s.row = Row{s.bind: VID(s.vids[s.pos])}
	s.pos++
	return true
}

func (s *VertexScan) Row() Row   { return s.row }
func (s *VertexScan) Err() error { return nil }
func (s *VertexScan) Close()     {}

// Expand binds `dst` to the out-neighbors of the row's `src` binding
// (spec §8.5 Expand). One child row fans out to many output rows.
//
// types restricts the expansion to those edge types (empty = any type the
// source carries). It is set by the typed constructors; the untyped ones
// leave it empty and preserve the old union-of-the-source behaviour.
type Expand struct {
	child Operator
	src   CursorSource
	varS  string
	varD  string
	types []uint16

	cur     index.Cursor
	curRow  Row
	row     Row
	err     error
	reverse bool
	both    bool
}

func NewExpand(child Operator, src CursorSource, varS, varD string) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD}
}

// NewExpandTyped is NewExpand restricted to the given edge types.
func NewExpandTyped(child Operator, src CursorSource, varS, varD string, types []uint16) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD, types: types}
}

// NewExpandIn binds dst from the IN-adjacency of the row's src binding.
func NewExpandIn(child Operator, src CursorSource, varS, varD string) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD, reverse: true}
}

// NewExpandInTyped is NewExpandIn restricted to the given edge types.
func NewExpandInTyped(child Operator, src CursorSource, varS, varD string, types []uint16) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD, reverse: true, types: types}
}

// NewExpandBoth binds dst from the union of the OUT- and IN-adjacency of
// the row's src binding — an undirected relationship, `(a)-[:R]-(b)`.
// Merge2 dedupes, so a vertex reachable both ways is bound once.
func NewExpandBoth(child Operator, src CursorSource, varS, varD string) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD, both: true}
}

// NewExpandBothTyped is NewExpandBoth restricted to the given edge types.
func NewExpandBothTyped(child Operator, src CursorSource, varS, varD string, types []uint16) *Expand {
	return &Expand{child: child, src: src, varS: varS, varD: varD, both: true, types: types}
}

func (e *Expand) Next() bool {
	if e.err != nil {
		return false
	}
	for {
		if e.cur != nil && !e.cur.AtEnd() {
			e.row = e.curRow.clone()
			e.row[e.varD] = VID(e.cur.Key())
			e.cur.Next()
			return true
		}
		e.release()
		if e.err != nil {
			return false
		}
		if !e.child.Next() {
			return false
		}
		e.curRow = e.child.Row()
		src, ok := e.curRow[e.varS].AsVID()
		if !ok {
			e.err = fmt.Errorf("exec: Expand: %q is not a vertex binding (%v)", e.varS, e.curRow[e.varS])
			return false
		}
		var err error
		switch {
		case e.both:
			e.cur, err = openBoth(e.src, src, e.types)
		case e.reverse:
			e.cur, err = openIn(e.src, src, e.types)
		default:
			e.cur, err = openOut(e.src, src, e.types)
		}
		if err != nil {
			e.err = err
			return false
		}
	}
}

// release closes the cursor for the current child row, if any, folding in
// any error it carried: a cursor that failed is exhausted, so without this
// a storage failure would read back as "no neighbours".
func (e *Expand) release() {
	if e.cur != nil {
		if err := e.cur.Err(); err != nil && e.err == nil {
			e.err = err
		}
		e.cur.Close()
		e.cur = nil
	}
}

func (e *Expand) Row() Row { return e.row }
func (e *Expand) Err() error {
	if e.err != nil {
		return e.err
	}
	return e.child.Err()
}

// Close releases the in-flight cursor as well as the child: a consumer that
// stops early (LIMIT) leaves one open.
func (e *Expand) Close() {
	e.release()
	e.child.Close()
}

// LTJBind intersects the out-adjacency of the row's `via` binding with the
// in-adjacency of the row's `to` binding, binding the intersection to
// `bind` — the cyclic-pattern operator (spec §8.4 LTJIntersect).
//
// Triangle (a)-[]->(b)-[]->(c)-[]->(a) with rows binding (a, b):
//
//	NewLTJBind(child, src, via="b", to="a", bind="c")
//
// Generalizes to k>2 relations: pass a slice of cursor factories.
type LTJBind struct {
	child Operator
	src   CursorSource
	via   string
	to    string
	bind  string

	pending []uint64 // buffered intersection for the current child row
	pos     int
	curRow  Row
	row     Row
	err     error
}

func NewLTJBind(child Operator, src CursorSource, via, to, bind string) *LTJBind {
	return &LTJBind{child: child, src: src, via: via, to: to, bind: bind}
}

func (l *LTJBind) Next() bool {
	if l.err != nil {
		return false
	}
	for {
		if l.pos < len(l.pending) {
			l.row = l.curRow.clone()
			l.row[l.bind] = VID(l.pending[l.pos])
			l.pos++
			return true
		}
		if !l.child.Next() {
			return false
		}
		l.curRow = l.child.Row()
		via, ok := l.curRow[l.via].AsVID()
		if !ok {
			l.err = fmt.Errorf("exec: LTJBind: %q is not a vertex binding (%v)", l.via, l.curRow[l.via])
			return false
		}
		to, ok := l.curRow[l.to].AsVID()
		if !ok {
			l.err = fmt.Errorf("exec: LTJBind: %q is not a vertex binding (%v)", l.to, l.curRow[l.to])
			return false
		}
		cs := []index.Cursor{
			l.src.Out(via),
			l.src.In(to),
		}
		// Intersect materializes into l.pending, so both cursors are done
		// with by the time it returns; it does not modify cs, so the same
		// slice releases them.
		l.pending = index.Collect(cs)
		err := index.FirstErr(cs)
		index.CloseAll(cs)
		if err != nil {
			l.err = err
			return false
		}
		l.pos = 0
	}
}

func (l *LTJBind) Row() Row { return l.row }
func (l *LTJBind) Err() error {
	if l.err != nil {
		return l.err
	}
	return l.child.Err()
}
func (l *LTJBind) Close() { l.child.Close() }

// Filter keeps rows satisfying pred (spec §8.5 Filter).
type Filter struct {
	child Operator
	pred  func(Row) bool
	row   Row
}

func NewFilter(child Operator, pred func(Row) bool) *Filter {
	return &Filter{child: child, pred: pred}
}

func (f *Filter) Next() bool {
	for f.child.Next() {
		if r := f.child.Row(); f.pred(r) {
			f.row = r
			return true
		}
	}
	return false
}

func (f *Filter) Row() Row   { return f.row }
func (f *Filter) Err() error { return f.child.Err() }
func (f *Filter) Close()     { f.child.Close() }

// Produce projects rows to the given variables (spec §8.5 Produce) and is
// the pipeline sink: it drives the DAG and emits to the client stream.
type Produce struct {
	child Operator
	cols  []string
	row   Row
}

func NewProduce(child Operator, cols []string) *Produce {
	return &Produce{child: child, cols: cols}
}

func (p *Produce) Next() bool {
	if !p.child.Next() {
		return false
	}
	r := p.child.Row()
	out := make(Row, len(p.cols))
	for _, c := range p.cols {
		out[c] = r[c] // absent -> the zero Value, which is null
	}
	p.row = out
	return true
}

func (p *Produce) Row() Row   { return p.row }
func (p *Produce) Err() error { return p.child.Err() }
func (p *Produce) Close()     { p.child.Close() }

// Project maps each row through fn, which may fail. It is the computed-
// column projection (spec §8.5 Produce over expressions).
type Project struct {
	child Operator
	cols  []string
	fn    func(Row) (Row, error)
	row   Row
	err   error
}

func NewProject(child Operator, cols []string, fn func(Row) (Row, error)) *Project {
	return &Project{child: child, cols: cols, fn: fn}
}

func (p *Project) Next() bool {
	if p.err != nil || !p.child.Next() {
		return false
	}
	out, err := p.fn(p.child.Row())
	if err != nil {
		p.err = err
		return false
	}
	p.row = out
	return true
}

func (p *Project) Row() Row { return p.row }
func (p *Project) Err() error {
	if p.err != nil {
		return p.err
	}
	return p.child.Err()
}
func (p *Project) Close() { p.child.Close() }

// Cols reports the output column names, in order — Bolt needs them for the
// RUN response before any row is pulled.
func (p *Project) Cols() []string { return p.cols }

// NewFilterErr is NewFilter with a predicate that can fail, storing the
// error for Err().
func NewFilterErr(child Operator, pred func(Row) (bool, error)) *FilterErr {
	return &FilterErr{child: child, pred: pred}
}

// FilterErr is a Filter whose predicate may fail.
type FilterErr struct {
	child Operator
	pred  func(Row) (bool, error)
	row   Row
	err   error
}

func (f *FilterErr) Next() bool {
	for f.child.Next() {
		r := f.child.Row()
		keep, err := f.pred(r)
		if err != nil {
			f.err = err
			return false
		}
		if keep {
			f.row = r
			return true
		}
	}
	return false
}

func (f *FilterErr) Row() Row { return f.row }
func (f *FilterErr) Err() error {
	if f.err != nil {
		return f.err
	}
	return f.child.Err()
}
func (f *FilterErr) Close() { f.child.Close() }

// Product is the nested-loop cross product of two independent subplans:
// a MATCH with more than one connected component, or two MATCH clauses that
// share no variable. The right side binds nothing the left side binds, so it
// is materialized once and replayed for every left row.
//
// Without this operator the planner has no way to express a disconnected
// pattern at all, and the temptation is to drop one component — which
// returns rows with silently unbound variables.
type Product struct {
	left, right Operator

	rights  []Row
	leftRow Row
	pos     int
	primed  bool
	row     Row
	err     error
}

func NewProduct(left, right Operator) *Product {
	return &Product{left: left, right: right}
}

func (p *Product) Next() bool {
	if p.err != nil {
		return false
	}
	if !p.primed {
		p.primed = true
		// The left side's first row comes before the right side is read.
		// An empty left needs no right at all, and a left that writes (an
		// Eager over a CREATE) must finish before a right that reads.
		if !p.left.Next() {
			return false
		}
		p.leftRow = p.left.Row()
		for p.right.Next() {
			p.rights = append(p.rights, p.right.Row().clone())
		}
		if err := p.right.Err(); err != nil {
			p.err = err
			return false
		}
		p.pos = 0
	}
	if len(p.rights) == 0 {
		return false
	}
	for {
		if p.pos < len(p.rights) {
			out := p.leftRow.clone()
			for k, v := range p.rights[p.pos] {
				out[k] = v
			}
			p.row = out
			p.pos++
			return true
		}
		if !p.left.Next() {
			return false
		}
		p.leftRow = p.left.Row()
		p.pos = 0
	}
}

func (p *Product) Row() Row { return p.row }

func (p *Product) Err() error {
	if p.err != nil {
		return p.err
	}
	if err := p.left.Err(); err != nil {
		return err
	}
	return p.right.Err()
}

func (p *Product) Close() {
	p.left.Close()
	p.right.Close()
}

func (r Row) clone() Row {
	out := make(Row, len(r)+1)
	for k, v := range r {
		out[k] = v
	}
	return out
}

// LTJDir is the direction of one intersection leg.
type LTJDir uint8

const (
	LTJOut  LTJDir = iota // the bound variable is in Out(leg)
	LTJIn                 // ... in In(leg)
	LTJBoth               // ... in either (an undirected relationship)
)

// LTJLeg is one already-bound variable participating in an intersection.
// Types restricts that leg to those edge types (empty = any type the
// source carries); a leg that names [:A] must not see [:B] neighbours even
// when the same plan touches both.
type LTJLeg struct {
	Var   string
	Dir   LTJDir
	Types []uint16
}

// LTJBindN is the general leapfrog intersection: bind `bind` to the
// vertices present in every leg's adjacency (spec §8.4 LTJIntersect).
//
// It generalises LTJBind in two directions that the pattern language
// actually needs: any number of legs, so a variable with three bound
// neighbours keeps all three constraints, and a per-leg direction, so an
// undirected relationship intersects the union of both adjacencies rather
// than silently becoming an out-edge.
type LTJBindN struct {
	child Operator
	src   CursorSource
	legs  []LTJLeg
	bind  string

	pending []uint64
	pos     int
	curRow  Row
	row     Row
	err     error
}

func NewLTJBindN(child Operator, src CursorSource, legs []LTJLeg, bind string) *LTJBindN {
	return &LTJBindN{child: child, src: src, legs: legs, bind: bind}
}

func (l *LTJBindN) Next() bool {
	if l.err != nil {
		return false
	}
	for {
		if l.pos < len(l.pending) {
			l.row = l.curRow.clone()
			l.row[l.bind] = VID(l.pending[l.pos])
			l.pos++
			return true
		}
		if !l.child.Next() {
			return false
		}
		l.curRow = l.child.Row()
		cs := make([]index.Cursor, 0, len(l.legs))
		for _, leg := range l.legs {
			vid, ok := l.curRow[leg.Var].AsVID()
			if !ok {
				index.CloseAll(cs)
				l.err = fmt.Errorf("exec: LTJBindN: %q is not a vertex binding (%v)",
					leg.Var, l.curRow[leg.Var])
				return false
			}
			var (
				c   index.Cursor
				err error
			)
			switch leg.Dir {
			case LTJIn:
				c, err = openIn(l.src, vid, leg.Types)
			case LTJBoth:
				c, err = openBoth(l.src, vid, leg.Types)
			default:
				c, err = openOut(l.src, vid, leg.Types)
			}
			if err != nil {
				index.CloseAll(cs)
				l.err = err
				return false
			}
			cs = append(cs, c)
		}
		l.pending = index.Collect(cs)
		err := index.FirstErr(cs)
		index.CloseAll(cs)
		if err != nil {
			l.err = err
			return false
		}
		l.pos = 0
	}
}

func (l *LTJBindN) Row() Row { return l.row }

func (l *LTJBindN) Err() error {
	if l.err != nil {
		return l.err
	}
	return l.child.Err()
}

func (l *LTJBindN) Close() { l.child.Close() }

// Unwind expands a list-valued expression into one row per element
// (`UNWIND $ids AS id`). An empty list produces no rows, which is what
// makes UNWIND usable as a filter.
type Unwind struct {
	child Operator
	bind  string
	fn    func(Row) ([]Value, error)

	curRow Row
	vals   []Value
	pos    int
	row    Row
	err    error
}

func NewUnwind(child Operator, bind string, fn func(Row) ([]Value, error)) *Unwind {
	return &Unwind{child: child, bind: bind, fn: fn}
}

func (u *Unwind) Next() bool {
	if u.err != nil {
		return false
	}
	for {
		if u.pos < len(u.vals) {
			out := u.curRow.clone()
			out[u.bind] = u.vals[u.pos]
			u.row = out
			u.pos++
			return true
		}
		if !u.child.Next() {
			return false
		}
		u.curRow = u.child.Row()
		vals, err := u.fn(u.curRow)
		if err != nil {
			u.err = err
			return false
		}
		u.vals, u.pos = vals, 0
	}
}

func (u *Unwind) Row() Row { return u.row }

func (u *Unwind) Err() error {
	if u.err != nil {
		return u.err
	}
	return u.child.Err()
}

func (u *Unwind) Close() { u.child.Close() }

// SingleRow is a one-row source with no bindings. It drives a plan that has
// no MATCH to scan — `UNWIND [1,2] AS x RETURN x`, or a leading MERGE.
type SingleRow struct{ done bool }

func NewSingleRow() *SingleRow { return &SingleRow{} }

func (s *SingleRow) Next() bool {
	if s.done {
		return false
	}
	s.done = true
	return true
}

func (s *SingleRow) Row() Row   { return Row{} }
func (s *SingleRow) Err() error { return nil }
func (s *SingleRow) Close()     {}

// Lazy builds its operator on the first Next. A scan compiled through it
// opens its cursor when the statement first asks for a row, not when the
// statement is compiled, so it sees what earlier clauses of the same
// statement wrote (the planner puts an Eager in front to make "earlier"
// mean "finished").
type Lazy struct {
	open func() (Operator, error)
	op   Operator
	err  error
	done bool
}

func NewLazy(open func() (Operator, error)) *Lazy { return &Lazy{open: open} }

func (l *Lazy) Next() bool {
	if l.err != nil || l.done {
		return false
	}
	if l.op == nil {
		op, err := l.open()
		if err != nil {
			l.err = err
			return false
		}
		l.op = op
	}
	return l.op.Next()
}

func (l *Lazy) Row() Row {
	if l.op == nil {
		return nil
	}
	return l.op.Row()
}

func (l *Lazy) Err() error {
	if l.err != nil {
		return l.err
	}
	if l.op == nil {
		return nil
	}
	return l.op.Err()
}

func (l *Lazy) Close() {
	l.done = true
	if l.op != nil {
		l.op.Close()
	}
}

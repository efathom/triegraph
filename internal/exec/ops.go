package exec

import (
	"sort"

	"triegraph/internal/kv"
)

// M1-4 operator set (plan §4.9): Aggregate, HashJoin, Sort, Limit,
// Optional, Merge — the Memgraph-adapted physical operators of spec §8.5
// not present in the original skeleton. v1 stays tuple-at-a-time over
// vertex-id Rows; property/value columns arrive with the factorized-vector
// rewrite in M2.

// ---------------------------------------------------------------------------
// Aggregate

// AggFunc enumerates the v1 aggregate functions. Input values are vertex
// ids (uint64); AVG uses integer division until property columns land in
// M2.
type AggFunc uint8

const (
	AggCount         AggFunc = iota // count input rows
	AggCountVar                     // count rows where the var is bound
	AggCountDistinct                // count distinct bound values of the var
	AggSum
	AggMin
	AggMax
	AggAvg
)

// Agg is one aggregate column produced by Aggregate.
type Agg struct {
	Func AggFunc
	Var  string // source variable (unused for AggCount)
	Out  string // result column name
}

type aggAcc struct {
	sum  Value
	min  Value
	max  Value
	cnt  uint64 // non-null value count (AggCountVar, Avg denominator)
	has  bool
	seen map[string]struct{} // AggCountDistinct
}

type aggState struct {
	rows uint64
	acc  []aggAcc
}

// Aggregate groups child rows by groupBy and emits one row per group.
// Groups emit in first-seen order; group-by with no aggregate columns is
// DISTINCT projection.
type Aggregate struct {
	child   Operator
	groupBy []string
	aggs    []Agg

	byKey  map[string]*aggState
	groups []string
	vals   map[string]Row // group var subset, keyed by group key
	out    []Row
	pos    int
	row    Row
	err    error // child failure observed while draining
}

func NewAggregate(child Operator, groupBy []string, aggs []Agg) *Aggregate {
	return &Aggregate{child: child, groupBy: groupBy, aggs: aggs}
}

// groupKeyRow builds the composite grouping key. An absent variable reads
// as the zero Value, which is null, so it groups with an explicit null —
// the two are the same thing to every other part of the engine and must not
// diverge here.
func groupKeyRow(r Row, keys []string) string {
	var b []byte
	for _, k := range keys {
		b = append(b, r[k].GroupKey()...)
		b = append(b, 0xFF) // field separator: GroupKey is not self-delimiting
	}
	return string(b)
}

func (a *Aggregate) Next() bool {
	if a.err != nil {
		return false
	}
	if a.byKey == nil {
		a.byKey = map[string]*aggState{}
		a.vals = map[string]Row{}
		for a.child.Next() {
			r := a.child.Row()
			key := groupKeyRow(r, a.groupBy)
			st := a.byKey[key]
			if st == nil {
				st = &aggState{acc: make([]aggAcc, len(a.aggs))}
				a.byKey[key] = st
				a.groups = append(a.groups, key)
				gv := make(Row, len(a.groupBy))
				for _, k := range a.groupBy {
					if v, ok := r[k]; ok {
						gv[k] = v
					}
				}
				a.vals[key] = gv
			}
			st.rows++
			for i, ag := range a.aggs {
				if ag.Func == AggCount {
					continue
				}
				v, ok := r[ag.Var]
				if !ok || v.IsNull() {
					continue // Cypher aggregates skip nulls
				}
				acc := &st.acc[i]
				switch ag.Func {
				case AggCountDistinct:
					if acc.seen == nil {
						acc.seen = map[string]struct{}{}
					}
					acc.seen[v.GroupKey()] = struct{}{}
				case AggCountVar:
					acc.cnt++
				case AggSum, AggAvg:
					acc.sum = addValues(acc.sum, v)
					acc.cnt++
				case AggMin:
					if !acc.has || Compare(v, acc.min) < 0 {
						acc.min = v
						acc.has = true
					}
				case AggMax:
					if !acc.has || Compare(v, acc.max) > 0 {
						acc.max = v
						acc.has = true
					}
				}
			}
		}
		// A child that fails mid-stream is not an empty suffix: emitting the
		// groups gathered so far would return a partial answer that looks
		// complete. Stop and surface the failure through Err instead.
		if err := a.child.Err(); err != nil {
			a.err = err
			return false
		}
		// Global aggregation (no group-by) over empty input still emits one
		// row with aggregate defaults (count(*)=0, ...), per Cypher semantics.
		if len(a.groupBy) == 0 && len(a.groups) == 0 {
			key := groupKeyRow(Row{}, a.groupBy)
			a.byKey[key] = &aggState{acc: make([]aggAcc, len(a.aggs))}
			a.groups = append(a.groups, key)
			a.vals[key] = Row{}
		}
		a.out = make([]Row, 0, len(a.groups))
		for _, key := range a.groups {
			st := a.byKey[key]
			row := a.vals[key].clone()
			for i, ag := range a.aggs {
				row[ag.Out] = emitAgg(ag, st, i)
			}
			a.out = append(a.out, row)
		}
	}
	if a.pos >= len(a.out) {
		return false
	}
	a.row = a.out[a.pos]
	a.pos++
	return true
}

// emitAgg renders one aggregate column. Cypher's empty-input answers are
// not all the same: count is 0, sum is 0, and min/max/avg are null. Reading
// the accumulator straight out would return whatever the zero Value is for
// a group whose variable was never bound, which is why `has` exists.
func emitAgg(ag Agg, st *aggState, i int) Value {
	acc := &st.acc[i]
	switch ag.Func {
	case AggCount:
		return Int(int64(st.rows))
	case AggCountVar:
		return Int(int64(acc.cnt))
	case AggCountDistinct:
		return Int(int64(len(acc.seen)))
	case AggSum:
		if acc.cnt == 0 {
			return Int(0) // sum of no rows is 0, not null
		}
		return acc.sum
	case AggMin:
		if !acc.has {
			return Null()
		}
		return acc.min
	case AggMax:
		if !acc.has {
			return Null()
		}
		return acc.max
	case AggAvg:
		if acc.cnt == 0 {
			return Null()
		}
		return avgValue(acc.sum, acc.cnt)
	}
	return Null()
}

// addValues sums two values, promoting to float when either is a float.
func addValues(a, b Value) Value {
	if a.IsNull() {
		return b
	}
	if b.IsNull() {
		return a
	}
	if af, ok := a.AsFloat(); ok {
		bf, _ := toFloat(b)
		return Float(af + bf)
	}
	if bf, ok := b.AsFloat(); ok {
		af, _ := toFloat(a)
		return Float(af + bf)
	}
	ai, _ := a.AsInt()
	bi, _ := b.AsInt()
	return Int(ai + bi)
}

// avgValue divides a sum by a count. The result is always a float, because
// Cypher's avg() is: integer division would report avg(25, 30) as 27.
func avgValue(sum Value, cnt uint64) Value {
	f, ok := sum.Number()
	if !ok || cnt == 0 {
		return Null()
	}
	return Float(f / float64(cnt))
}

// toFloat coerces an Int or Float to float64.
func toFloat(v Value) (float64, bool) {
	if f, ok := v.AsFloat(); ok {
		return f, true
	}
	if i, ok := v.AsInt(); ok {
		return float64(i), true
	}
	return 0, false
}

func (a *Aggregate) Row() Row { return a.row }
func (a *Aggregate) Err() error {
	if a.err != nil {
		return a.err
	}
	return a.child.Err()
}
func (a *Aggregate) Close() { a.child.Close() }

// ---------------------------------------------------------------------------
// HashJoin

// HashJoin is the inner equi-join on a single variable pair (spec §8.5).
// The left child is the build side; right rows probe the hash table.
// Output rows merge left and right bindings (right wins on a name clash);
// rows with an unbound join key never match (SQL null semantics).
type HashJoin struct {
	left, right       Operator
	leftKey, rightKey string

	byKey map[string][]Row
	build []Row
	pos   int
	row   Row
}

func NewHashJoin(left, right Operator, leftKey, rightKey string) *HashJoin {
	return &HashJoin{left: left, right: right, leftKey: leftKey, rightKey: rightKey}
}

func (h *HashJoin) Next() bool {
	if h.byKey == nil {
		h.byKey = map[string][]Row{}
		for h.left.Next() {
			r := h.left.Row()
			k, ok := r[h.leftKey]
			if !ok || k.IsNull() {
				continue // a null join key matches nothing (SQL semantics)
			}
			h.byKey[k.GroupKey()] = append(h.byKey[k.GroupKey()], r.clone())
		}
	}
	for {
		if h.pos < len(h.build) {
			out := h.build[h.pos].clone()
			for k, v := range h.right.Row() {
				out[k] = v
			}
			h.row = out
			h.pos++
			return true
		}
		if !h.right.Next() {
			return false
		}
		rk, ok := h.right.Row()[h.rightKey]
		if !ok || rk.IsNull() {
			continue
		}
		h.build = h.byKey[rk.GroupKey()]
		h.pos = 0
	}
}

func (h *HashJoin) Row() Row { return h.row }

func (h *HashJoin) Err() error {
	if err := h.left.Err(); err != nil {
		return err
	}
	return h.right.Err()
}

func (h *HashJoin) Close() {
	h.left.Close()
	h.right.Close()
}

// ---------------------------------------------------------------------------
// Sort

// Sort materializes the child and emits rows in order of the given key
// variables (ascending or descending per key; stable). An unbound key is
// null, and Compare puts null last ascending, matching Cypher.
type Sort struct {
	child Operator
	keys  []string
	desc  []bool

	rows   []Row
	loaded bool
	pos    int
	row    Row
	err    error // child failure observed while draining
}

// NewSort normalizes desc to one entry per key: a missing entry means
// ascending, and extra entries are ignored. Indexing desc by key position
// without this turns a planner mismatch into a panic inside sort.
func NewSort(child Operator, keys []string, desc []bool) *Sort {
	d := make([]bool, len(keys))
	copy(d, desc)
	return &Sort{child: child, keys: keys, desc: d}
}

func (s *Sort) less(a, b Row) bool {
	for i, k := range s.keys {
		// A missing key reads as null, and Compare already orders null
		// last ascending — no separate absent-key branch is needed.
		c := Compare(a[k], b[k])
		if c == 0 {
			continue
		}
		if s.desc[i] {
			return c > 0
		}
		return c < 0
	}
	return false
}

func (s *Sort) Next() bool {
	// `loaded`, not `rows == nil`: a child that yields nothing would
	// otherwise be re-driven on every call.
	if !s.loaded {
		s.loaded = true
		for s.child.Next() {
			s.rows = append(s.rows, s.child.Row().clone())
		}
		// A child that fails mid-stream is not an empty suffix: sorting and
		// emitting the rows gathered so far would return a partial answer
		// that looks complete. Stop and surface the failure instead.
		if err := s.child.Err(); err != nil {
			s.err = err
			return false
		}
		sort.SliceStable(s.rows, func(i, j int) bool { return s.less(s.rows[i], s.rows[j]) })
	}
	if s.err != nil {
		return false
	}
	if s.pos >= len(s.rows) {
		return false
	}
	s.row = s.rows[s.pos]
	s.pos++
	return true
}

func (s *Sort) Row() Row { return s.row }
func (s *Sort) Err() error {
	if s.err != nil {
		return s.err
	}
	return s.child.Err()
}
func (s *Sort) Close() { s.child.Close() }

// ---------------------------------------------------------------------------
// Limit

// Limit skips skip rows and emits at most take rows (ORDER BY ... SKIP n
// LIMIT m, spec §8.1). take==0 emits nothing.
type Limit struct {
	child   Operator
	skip    uint64
	take    uint64
	seen    uint64
	emitted uint64
	row     Row
	// stopped records that the take is exhausted and the child has been
	// closed. Closing on exhaustion (rather than waiting for the consumer's
	// Close) releases the in-flight cursor as soon as LIMIT stops asking —
	// a consumer that got its rows and never calls Close must not pin a
	// read transaction. Close is idempotent on every operator, so closing
	// here and again in Close is safe.
	stopped bool
}

func NewLimit(child Operator, skip, take uint64) *Limit {
	return &Limit{child: child, skip: skip, take: take}
}

func (l *Limit) Next() bool {
	for {
		if l.emitted >= l.take {
			if !l.stopped {
				l.stopped = true
				l.child.Close()
			}
			return false
		}
		if !l.child.Next() {
			return false
		}
		l.seen++
		if l.seen <= l.skip {
			continue
		}
		l.row = l.child.Row()
		l.emitted++
		return true
	}
}

func (l *Limit) Row() Row   { return l.row }
func (l *Limit) Err() error { return l.child.Err() }
func (l *Limit) Close()     { l.child.Close() }

// ---------------------------------------------------------------------------
// Optional

// Optional is the apply-with-left-outer semantics of OPTIONAL MATCH
// (spec §8.1; syntax lands in M2): for each left row, a fresh right
// subplan is driven; if it yields any rows, each is merged with the left
// row; if it yields none, the left row alone is emitted (right bindings
// absent = null).
type Optional struct {
	left    Operator
	right   func() Operator
	leftRow Row
	cur     Operator
	matched bool
	row     Row
	subErr  error // first error from an exhausted right subplan
}

func NewOptional(left Operator, right func() Operator) *Optional {
	return &Optional{left: left, right: right}
}

func (o *Optional) Next() bool {
	for {
		if o.cur != nil {
			if o.cur.Next() {
				out := o.leftRow.clone()
				for k, v := range o.cur.Row() {
					out[k] = v
				}
				o.row = out
				o.matched = true
				return true
			}
			if err := o.cur.Err(); err != nil && o.subErr == nil {
				o.subErr = err
			}
			o.cur.Close() // release the exhausted subplan's cursors/txn
			o.cur = nil
			if o.subErr != nil {
				return false
			}
			if !o.matched {
				o.row = o.leftRow.clone()
				return true
			}
			continue
		}
		if !o.left.Next() {
			return false
		}
		o.leftRow = o.left.Row().clone()
		o.matched = false
		o.cur = o.right()
	}
}

func (o *Optional) Row() Row { return o.row }

func (o *Optional) Err() error {
	if err := o.left.Err(); err != nil {
		return err
	}
	if o.cur != nil {
		return o.cur.Err()
	}
	return o.subErr
}

func (o *Optional) Close() {
	o.left.Close()
	if o.cur != nil {
		o.cur.Close()
	}
}

// ---------------------------------------------------------------------------
// Merge (MERGE clause)

// WriteSource is the write seam for the MERGE operator (spec §8.3
// match-then-create): match by label set, allocate a fresh vid, or create
// a vertex stub with its label-index entries. The kv-backed adapter wraps
// a *kv.Txn inside a single Update.
type WriteSource interface {
	MatchVertex(pid uint32, labels []uint16) (uint64, bool, error)
	NextVertexID(pid uint32) (uint64, error)
	CreateVertex(pid uint32, vid uint64, labels []uint16) error
}

// kvWriteSource adapts kv.Txn to WriteSource.
type kvWriteSource struct{ txn *kv.Txn }

func NewKVWriteSource(txn *kv.Txn) WriteSource { return &kvWriteSource{txn: txn} }

func (w *kvWriteSource) MatchVertex(pid uint32, labels []uint16) (uint64, bool, error) {
	return w.txn.FirstLabelVertex(pid, labels)
}
func (w *kvWriteSource) NextVertexID(pid uint32) (uint64, error) {
	return w.txn.NextVertexID(pid)
}
func (w *kvWriteSource) CreateVertex(pid uint32, vid uint64, labels []uint16) error {
	return w.txn.CreateVertex(pid, vid, labels)
}

// MergeNode implements MERGE for a single vertex binding (spec §8.3):
// if the bound variable is already set, it is left untouched (ON MATCH);
// otherwise match an existing vertex with the label set — bind it — or
// create a fresh vertex and bind it (ON CREATE). A write error stops the
// operator and is surfaced through Err, which every parent operator
// forwards.
type MergeNode struct {
	child  Operator
	ws     WriteSource
	pid    uint32
	bind   string
	labels []uint16
	err    error
	row    Row
}

func NewMergeNode(child Operator, ws WriteSource, pid uint32, bind string, labels []uint16) *MergeNode {
	return &MergeNode{child: child, ws: ws, pid: pid, bind: bind, labels: labels}
}

func (m *MergeNode) Next() bool {
	if m.err != nil {
		return false
	}
	if !m.child.Next() {
		return false
	}
	out := m.child.Row().clone()
	if _, bound := out[m.bind]; !bound {
		if vid, found, err := m.ws.MatchVertex(m.pid, m.labels); err != nil {
			m.err = err
			return false
		} else if found {
			out[m.bind] = VID(vid)
		} else {
			vid, err := m.ws.NextVertexID(m.pid)
			if err != nil {
				m.err = err
				return false
			}
			if err := m.ws.CreateVertex(m.pid, vid, m.labels); err != nil {
				m.err = err
				return false
			}
			out[m.bind] = VID(vid)
		}
	}
	m.row = out
	return true
}

func (m *MergeNode) Row() Row { return m.row }

// Err reports the write error that stopped the operator, or the child's.
func (m *MergeNode) Err() error {
	if m.err != nil {
		return m.err
	}
	return m.child.Err()
}

func (m *MergeNode) Close() { m.child.Close() }

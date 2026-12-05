package exec

import (
	"fmt"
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

// VertexFinder finds the vertices a MERGE may match, as the transaction
// sees them at the moment of the call: a vertex an earlier row of the
// same clause created is found.
type VertexFinder interface {
	// LabelVertices lists the vertices carrying label; 0 lists every vertex.
	LabelVertices(label uint16) ([]uint64, error)
	// ExtIDVertex looks a vertex up in the external-id dictionary.
	ExtIDVertex(label uint16, ext uint64) (uint64, bool, error)
}

// KVVertexFinder reads one partition's label index, vertex stubs and
// ext-id dictionary inside a transaction, through its overlay.
type KVVertexFinder struct {
	txn *kv.Txn
	pid uint32
}

func NewKVVertexFinder(x *kv.Txn, pid uint32) *KVVertexFinder {
	return &KVVertexFinder{txn: x, pid: pid}
}

func (f *KVVertexFinder) LabelVertices(label uint16) ([]uint64, error) {
	c := f.txn.LabelCursor(f.pid, label)
	if label == 0 {
		c = f.txn.VertexCursor(f.pid)
	}
	defer c.Close()
	var out []uint64
	for ; !c.AtEnd(); c.Next() {
		out = append(out, c.Key())
	}
	return out, c.Err()
}

func (f *KVVertexFinder) ExtIDVertex(label uint16, ext uint64) (uint64, bool, error) {
	return f.txn.LookupExtID(f.pid, label, ext)
}

// MergeReads is what a MERGE reads to decide whether its pattern exists.
// Props must also be an EdgePropertySource when the pattern's
// relationship has properties, and a PropertyLister when an action
// replaces properties (`SET x = map`).
type MergeReads struct {
	Vertices VertexFinder
	Labels   LabelSource
	Props    PropertySource
	Edges    EdgeSource
}

// MergeNode is one node of a MERGE pattern. Bound means it is taken from
// the row (an earlier clause); the rest are matched or created. Props
// evaluates the pattern's property map; a MERGE property may not be null,
// so the evaluator refuses one.
type MergeNode struct {
	Var    string // "" for an anonymous node
	Bound  bool
	Labels []uint16
	Props  PropsFunc // nil: no properties
}

// MergeRel is the relationship of a MERGE pattern between Nodes[0] and
// Nodes[1]. Dir is the pattern's direction read left to right: ExpandOut
// is 0->1, ExpandIn 1->0, ExpandBoth either way (created as 0->1, as
// Neo4j does). Loop: both ends are Nodes[0] (`(a)-[:R]->(a)`).
type MergeRel struct {
	Var   string
	EType uint16
	Dir   ExpandDir
	Loop  bool
	Props PropsFunc
}

// MergePattern is a resolved MERGE: one node, or two nodes and the
// relationship between them. ExtIDProp, when HasExtID, is the external-id
// property: a labelled node whose map gives it an integer is looked up in
// the ext-id dictionary instead of scanning its label.
type MergePattern struct {
	Nodes     []MergeNode
	Rel       *MergeRel
	ExtIDProp uint16
	HasExtID  bool
}

// Merge matches its pattern for each input row and passes on one row per
// match with the pattern's variables bound, after applying the ON MATCH
// items to it; with no match it creates the pattern and passes on that
// one row, after applying the ON CREATE items.
//
// The match reads the transaction as it stands at that row, so a later
// row sees what an earlier row of the same clause created (Neo4j's
// semantics: `UNWIND [1, 1] AS x MERGE (:P {k: x})` makes one node).
//
// Nothing locks what the match read: two transactions that MERGE the
// same pattern concurrently may both create it, as in Neo4j without a
// uniqueness constraint. A labelled node with an integer `id` is the
// exception: both creations write its ext-id dictionary entry, so the
// second to commit fails with a conflict.
type Merge struct {
	child    Operator
	w        TxWriter
	r        MergeReads
	pat      MergePattern
	onMatch  []SetItem
	onCreate []SetItem
	set      *Set // applies the actions
	pending  []Row
	row      Row
	err      error
}

func NewMerge(child Operator, w TxWriter, r MergeReads, pattern MergePattern, onMatch, onCreate []SetItem) *Merge {
	lister, _ := r.Props.(PropertyLister)
	return &Merge{child: child, w: w, r: r, pat: pattern, onMatch: onMatch, onCreate: onCreate,
		set: NewSet(nil, w, lister, nil)}
}

func (m *Merge) Next() bool {
	for {
		if m.err != nil {
			return false
		}
		if len(m.pending) > 0 {
			m.row = m.pending[0]
			m.pending[0] = nil
			m.pending = m.pending[1:]
			return true
		}
		if !m.child.Next() {
			return false
		}
		rows, err := m.apply(m.child.Row())
		if err != nil {
			m.err = err
			return false
		}
		m.pending = rows
	}
}

// apply merges the pattern for one input row and returns the rows it
// passes on, actions applied.
func (m *Merge) apply(in Row) ([]Row, error) {
	wants := make([]map[uint16]Value, len(m.pat.Nodes))
	for i, n := range m.pat.Nodes {
		w, err := evalProps(n.Props, in)
		if err != nil {
			return nil, err
		}
		wants[i] = w
	}
	var relWant map[uint16]Value
	if m.pat.Rel != nil {
		w, err := evalProps(m.pat.Rel.Props, in)
		if err != nil {
			return nil, err
		}
		relWant = w
	}
	var rows []Row
	var err error
	if m.pat.Rel == nil {
		rows, err = m.matchNode(in, wants[0])
	} else {
		rows, err = m.matchRel(in, wants, relWant)
	}
	if err != nil {
		return nil, err
	}
	actions := m.onMatch
	if len(rows) == 0 {
		row, err := m.create(in, wants, relWant)
		if err != nil {
			return nil, err
		}
		rows, actions = []Row{row}, m.onCreate
	}
	for _, row := range rows {
		for _, it := range actions {
			if err := m.set.apply(it, row); err != nil {
				return nil, err
			}
		}
	}
	return rows, nil
}

// matchNode finds every vertex that carries the node's labels and
// properties.
func (m *Merge) matchNode(in Row, want map[uint16]Value) ([]Row, error) {
	n := m.pat.Nodes[0]
	vids, err := m.candidates(n, want)
	if err != nil {
		return nil, err
	}
	var rows []Row
	for _, vid := range vids {
		ok, err := m.nodeMatches(vid, n, want)
		if err != nil {
			return nil, err
		}
		if ok {
			rows = append(rows, bindMerge(in, n.Var, VID(vid)))
		}
	}
	return rows, nil
}

// candidates lists the vertices an unbound node may be: one from the
// ext-id dictionary when the node is labelled and its map gives an
// integer id, otherwise its first label's (or every) vertex.
func (m *Merge) candidates(n MergeNode, want map[uint16]Value) ([]uint64, error) {
	var label uint16
	if len(n.Labels) > 0 {
		label = n.Labels[0]
		if ext, ok := want[m.pat.ExtIDProp].AsInt(); ok && m.pat.HasExtID {
			vid, found, err := m.r.Vertices.ExtIDVertex(label, uint64(ext))
			if err != nil || !found {
				return nil, err
			}
			return []uint64{vid}, nil
		}
	}
	return m.r.Vertices.LabelVertices(label)
}

// nodeMatches reports whether vid carries every label and property the
// node asks for.
func (m *Merge) nodeMatches(vid uint64, n MergeNode, want map[uint16]Value) (bool, error) {
	for _, l := range n.Labels {
		has, err := m.r.Labels.HasLabel(vid, l)
		if err != nil || !has {
			return false, err
		}
	}
	for _, p := range sortedProps(want) {
		got, err := m.r.Props.Prop(vid, p)
		if err != nil {
			return false, err
		}
		if got.IsNull() || Compare(got, want[p]) != 0 {
			return false, nil
		}
	}
	return true, nil
}

// edgeMatches reports whether e carries every property the relationship
// asks for.
func (m *Merge) edgeMatches(e EdgeRef, want map[uint16]Value) (bool, error) {
	if len(want) == 0 {
		return true, nil
	}
	src, ok := m.r.Props.(EdgePropertySource)
	if !ok {
		return false, fmt.Errorf("exec: MERGE: relationship properties cannot be read here")
	}
	for _, p := range sortedProps(want) {
		got, err := src.EdgeProp(e, p)
		if err != nil {
			return false, err
		}
		if got.IsNull() || Compare(got, want[p]) != 0 {
			return false, nil
		}
	}
	return true, nil
}

// boundVID is a bound pattern node's vertex. A null one cannot take part
// in a relationship, as in Neo4j.
func boundVID(row Row, v string) (uint64, error) {
	val := row[v]
	if val.IsNull() {
		return 0, fmt.Errorf("exec: MERGE: %q is null; a relationship cannot be merged to a null node", v)
	}
	vid, ok := val.AsVID()
	if !ok {
		return 0, fmt.Errorf("exec: MERGE: %q is not a node (%v)", v, val)
	}
	return vid, nil
}

// matchRel finds every edge of the relationship's type, direction and
// properties whose ends are the bound nodes or match the unbound ones.
// It walks from a bound end when there is one.
func (m *Merge) matchRel(in Row, wants []map[uint16]Value, relWant map[uint16]Value) ([]Row, error) {
	rel := m.pat.Rel
	start, other := 0, 1
	if !m.pat.Nodes[0].Bound && m.pat.Nodes[1].Bound && !rel.Loop {
		start, other = 1, 0
	}
	sn, on := m.pat.Nodes[start], m.pat.Nodes[other]
	var starts []uint64
	if sn.Bound {
		vid, err := boundVID(in, sn.Var)
		if err != nil {
			return nil, err
		}
		starts = []uint64{vid}
	} else {
		cands, err := m.candidates(sn, wants[start])
		if err != nil {
			return nil, err
		}
		for _, vid := range cands {
			ok, err := m.nodeMatches(vid, sn, wants[start])
			if err != nil {
				return nil, err
			}
			if ok {
				starts = append(starts, vid)
			}
		}
	}
	var otherVID uint64
	if on.Bound && !rel.Loop {
		vid, err := boundVID(in, on.Var)
		if err != nil {
			return nil, err
		}
		otherVID = vid
	}
	dir := rel.Dir
	if start == 1 {
		dir = flipExpand(dir)
	}
	var rows []Row
	for _, s := range starts {
		edges, err := m.edgesFrom(s, rel.EType, dir)
		if err != nil {
			return nil, err
		}
		for _, ef := range edges {
			e, far := ef.edge, ef.far
			switch {
			case rel.Loop:
				if far != s {
					continue
				}
			case on.Bound:
				if far != otherVID {
					continue
				}
			default:
				ok, err := m.nodeMatches(far, on, wants[other])
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}
			ok, err := m.edgeMatches(e, relWant)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			row := bindMerge(in, sn.Var, VID(s))
			if !rel.Loop && on.Var != "" {
				row[on.Var] = VID(far)
			}
			if rel.Var != "" {
				row[rel.Var] = Edge(e)
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

type edgeFar struct {
	edge EdgeRef
	far  uint64
}

// edgesFrom lists vid's edges of etype in dir, each with its other end.
// Under ExpandBoth a self-loop is listed once.
func (m *Merge) edgesFrom(vid uint64, etype uint16, dir ExpandDir) ([]edgeFar, error) {
	var out []edgeFar
	types := []uint16{etype}
	if dir != ExpandIn {
		es, err := m.r.Edges.Edges(vid, true, types)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			out = append(out, edgeFar{e, e.Dst})
		}
	}
	if dir != ExpandOut {
		es, err := m.r.Edges.Edges(vid, false, types)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			if dir == ExpandBoth && e.Src == e.Dst {
				continue
			}
			out = append(out, edgeFar{e, e.Src})
		}
	}
	return out, nil
}

func flipExpand(d ExpandDir) ExpandDir {
	switch d {
	case ExpandOut:
		return ExpandIn
	case ExpandIn:
		return ExpandOut
	}
	return d
}

// create writes the whole pattern: every unbound node, then the
// relationship.
func (m *Merge) create(in Row, wants []map[uint16]Value, relWant map[uint16]Value) (Row, error) {
	row := in.clone()
	vids := make([]uint64, len(m.pat.Nodes))
	for i, n := range m.pat.Nodes {
		switch {
		case n.Bound:
			vid, err := boundVID(row, n.Var)
			if err != nil {
				return nil, err
			}
			vids[i] = vid
		case i == 1 && m.pat.Rel != nil && m.pat.Rel.Loop:
			vids[i] = vids[0]
		default:
			vid, err := m.w.CreateVertex(n.Labels, wants[i])
			if err != nil {
				return nil, err
			}
			vids[i] = vid
			if n.Var != "" {
				row[n.Var] = VID(vid)
			}
		}
	}
	if rel := m.pat.Rel; rel != nil {
		src, dst := vids[0], vids[1]
		if rel.Dir == ExpandIn {
			src, dst = dst, src
		}
		e, err := m.w.CreateEdge(src, dst, rel.EType, relWant)
		if err != nil {
			return nil, err
		}
		if rel.Var != "" {
			row[rel.Var] = Edge(e)
		}
	}
	return row, nil
}

// bindMerge copies in with v bound to val (v "" binds nothing).
func bindMerge(in Row, v string, val Value) Row {
	row := in.clone()
	if v != "" {
		row[v] = val
	}
	return row
}

func (m *Merge) Row() Row { return m.row }

// Err reports the error that stopped the operator, or the child's.
func (m *Merge) Err() error {
	if m.err != nil {
		return m.err
	}
	return m.child.Err()
}

func (m *Merge) Close() { m.child.Close() }

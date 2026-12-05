package exec

import (
	"fmt"

	"triegraph/internal/kv"
)

// ---------------------------------------------------------------------------
// Merge (MERGE clause)

// VertexFinder finds the vertices a MERGE may match, as the transaction
// sees them at the moment of the call: a vertex an earlier row of the
// same clause created is found.
type VertexFinder interface {
	// LabelVertices calls fn for each vertex carrying label (0: every
	// vertex), streaming; an error from fn stops it and is returned.
	LabelVertices(label uint16, fn func(vid uint64) error) error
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

func (f *KVVertexFinder) LabelVertices(label uint16, fn func(vid uint64) error) error {
	c := f.txn.LabelCursor(f.pid, label)
	if label == 0 {
		c = f.txn.VertexCursor(f.pid)
	}
	defer c.Close()
	for ; !c.AtEnd(); c.Next() {
		if err := fn(c.Key()); err != nil {
			return err
		}
	}
	return c.Err()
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

// Check reports what these reads cannot do for a MERGE of pattern with
// these actions: read relationship properties, or list properties for
// `SET x = map`. Compile calls it, so a misconfigured env fails before
// the first row rather than on it.
func (r MergeReads) Check(pattern MergePattern, onMatch, onCreate []SetItem) error {
	if r.Vertices == nil || r.Labels == nil || r.Props == nil || (pattern.Rel != nil && r.Edges == nil) {
		return fmt.Errorf("exec: MERGE: the transaction cannot be read here")
	}
	if pattern.Rel != nil && pattern.Rel.Props != nil {
		if _, ok := r.Props.(EdgePropertySource); !ok {
			return fmt.Errorf("exec: MERGE: relationship properties cannot be read here")
		}
	}
	for _, it := range append(append([]SetItem(nil), onMatch...), onCreate...) {
		if it.Kind != ReplaceProperties {
			continue
		}
		if _, ok := r.Props.(PropertyLister); !ok {
			return fmt.Errorf("exec: MERGE: SET %s = map: the properties cannot be listed here", it.Var)
		}
	}
	return nil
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
// second to commit fails with a conflict. For the same reason a MERGE
// whose integer id another node of its label already holds, but whose
// other labels or properties that node lacks, does not match it and
// fails to create (ErrDuplicateExternalID), as in Neo4j with a
// uniqueness constraint.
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
	var rows []Row
	err := m.eachMatch(n, want, func(vid uint64) error {
		rows = append(rows, bindMerge(in, n.Var, VID(vid)))
		return nil
	})
	return rows, err
}

// eachMatch calls fn for every vertex an unbound node matches. The
// candidates are streamed: one from the ext-id dictionary when the node
// is labelled and its map gives an integer id, otherwise its first
// label's (or every) vertex, whose first label needs no second check.
func (m *Merge) eachMatch(n MergeNode, want map[uint16]Value, fn func(vid uint64) error) error {
	check := func(vid uint64, labels []uint16) error {
		ok, err := m.carries(vid, labels, want)
		if err != nil || !ok {
			return err
		}
		return fn(vid)
	}
	if len(n.Labels) == 0 {
		return m.r.Vertices.LabelVertices(0, func(vid uint64) error { return check(vid, nil) })
	}
	if ext, ok := want[m.pat.ExtIDProp].AsInt(); ok && m.pat.HasExtID {
		vid, found, err := m.r.Vertices.ExtIDVertex(n.Labels[0], uint64(ext))
		if err != nil || !found {
			return err
		}
		return check(vid, n.Labels)
	}
	return m.r.Vertices.LabelVertices(n.Labels[0], func(vid uint64) error { return check(vid, n.Labels[1:]) })
}

// nodeMatches reports whether vid carries every label and property the
// node asks for.
func (m *Merge) nodeMatches(vid uint64, n MergeNode, want map[uint16]Value) (bool, error) {
	return m.carries(vid, n.Labels, want)
}

// carries reports whether vid carries the labels and the properties.
func (m *Merge) carries(vid uint64, labels []uint16, want map[uint16]Value) (bool, error) {
	for _, l := range labels {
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
		err := m.eachMatch(sn, wants[start], func(vid uint64) error {
			starts = append(starts, vid)
			return nil
		})
		if err != nil {
			return nil, err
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

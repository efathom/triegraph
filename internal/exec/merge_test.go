package exec

import (
	"slices"
	"testing"
)

// mergeGraph is an in-memory graph that is both a MERGE's writer and its
// reads, so a write is visible to the next read at once, as a
// transaction's overlay makes it.
type mergeGraph struct {
	TxWriter
	next   uint64
	labels map[uint64][]uint16
	props  map[uint64]map[uint16]Value
	edges  []EdgeRef
}

func newMergeGraph() *mergeGraph {
	return &mergeGraph{next: 100, labels: map[uint64][]uint16{}, props: map[uint64]map[uint16]Value{}}
}

func (g *mergeGraph) reads() MergeReads {
	return MergeReads{Vertices: g, Labels: g, Props: g, Edges: g}
}

func (g *mergeGraph) CreateVertex(labels []uint16, props map[uint16]Value) (uint64, error) {
	g.next++
	g.labels[g.next] = labels
	g.props[g.next] = map[uint16]Value{}
	for p, v := range props {
		g.props[g.next][p] = v
	}
	return g.next, nil
}

func (g *mergeGraph) CreateEdge(src, dst uint64, et uint16, _ map[uint16]Value) (EdgeRef, error) {
	e := EdgeRef{Src: src, Dst: dst, EType: et, Seq: uint64(len(g.edges) + 1)}
	g.edges = append(g.edges, e)
	return e, nil
}

func (g *mergeGraph) SetProp(vid uint64, p uint16, v Value) error {
	g.props[vid][p] = v
	return nil
}

func (g *mergeGraph) LabelVertices(label uint16, fn func(uint64) error) error {
	var out []uint64
	for vid, ls := range g.labels {
		if label == 0 || slices.Contains(ls, label) {
			out = append(out, vid)
		}
	}
	slices.Sort(out)
	for _, vid := range out {
		if err := fn(vid); err != nil {
			return err
		}
	}
	return nil
}

func (g *mergeGraph) ExtIDVertex(uint16, uint64) (uint64, bool, error) { return 0, false, nil }

func (g *mergeGraph) HasLabel(vid uint64, l uint16) (bool, error) {
	return slices.Contains(g.labels[vid], l), nil
}

func (g *mergeGraph) Prop(vid uint64, p uint16) (Value, error) { return g.props[vid][p], nil }

func (g *mergeGraph) Edges(vid uint64, out bool, types []uint16) ([]EdgeRef, error) {
	var refs []EdgeRef
	for _, e := range g.edges {
		end := e.Dst
		if out {
			end = e.Src
		}
		if end == vid && slices.Contains(types, e.EType) {
			refs = append(refs, e)
		}
	}
	return refs, nil
}

func constProps(p uint16, v Value) PropsFunc {
	return func(Row) (map[uint16]Value, error) { return map[uint16]Value{p: v}, nil }
}

// Each row reads what the rows before it created; ON CREATE runs on the
// row that created and ON MATCH on the rows that matched.
func TestMergeMatchesWhatEarlierRowsCreated(t *testing.T) {
	g := newMergeGraph()
	const label, k, seen = 1, 2, 3
	onMatch := []SetItem{{Kind: SetProperty, Var: "n", Prop: seen,
		Value: func(Row) (Value, error) { return Bool(true), nil }}}
	m := NewMerge(newRowSource([]Row{{}, {}, {}}), g, g.reads(),
		MergePattern{Nodes: []MergeNode{{Var: "n", Labels: []uint16{label}, Props: constProps(k, Int(1))}}},
		onMatch, nil)
	got := collect(m)
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || len(g.labels) != 1 {
		t.Fatalf("rows = %v, vertices = %v; want 3 rows over one vertex", got, g.labels)
	}
	vid := vidOf(got[0]["n"])
	if vidOf(got[1]["n"]) != vid || vidOf(got[2]["n"]) != vid {
		t.Fatalf("rows bind different vertices: %v", got)
	}
	if v, _ := g.props[vid][seen].AsBool(); !v {
		t.Fatalf("ON MATCH did not run: %v", g.props[vid])
	}
}

// A relationship MERGE between bound nodes creates the edge once, and
// matches it written in either direction when undirected.
func TestMergeRelationshipCreatesOnce(t *testing.T) {
	g := newMergeGraph()
	a, _ := g.CreateVertex(nil, nil)
	b, _ := g.CreateVertex(nil, nil)
	for _, tc := range []struct {
		from, to uint64
		dir      ExpandDir
	}{{a, b, ExpandOut}, {a, b, ExpandOut}, {b, a, ExpandIn}, {b, a, ExpandBoth}} {
		pat := MergePattern{
			Nodes: []MergeNode{{Var: "x", Bound: true}, {Var: "y", Bound: true}},
			Rel:   &MergeRel{Var: "r", EType: 9, Dir: tc.dir},
		}
		m := NewMerge(newRowSource([]Row{{"x": VID(tc.from), "y": VID(tc.to)}}), g, g.reads(), pat, nil, nil)
		got := collect(m)
		if err := m.Err(); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("rows = %v, want 1", got)
		}
	}
	if len(g.edges) != 1 || g.edges[0].Src != a || g.edges[0].Dst != b {
		t.Fatalf("edges = %v, want one a->b", g.edges)
	}
}

func TestMergeReadsCheckRefusesMissingCapabilities(t *testing.T) {
	g := newMergeGraph()
	// Props that is only a PropertySource: no edge properties, no listing.
	r := MergeReads{Vertices: g, Labels: g, Props: propOnly{g}, Edges: g}
	rel := MergePattern{Nodes: []MergeNode{{Var: "a"}, {Var: "b"}},
		Rel: &MergeRel{EType: 1, Props: constProps(1, Int(1))}}
	if err := r.Check(rel, nil, nil); err == nil {
		t.Error("relationship properties: Check = nil")
	}
	node := MergePattern{Nodes: []MergeNode{{Var: "a"}}}
	if err := r.Check(node, nil, []SetItem{{Kind: ReplaceProperties, Var: "a"}}); err == nil {
		t.Error("SET a = map: Check = nil")
	}
	if err := r.Check(node, []SetItem{{Kind: SetProperty, Var: "a"}}, nil); err != nil {
		t.Errorf("a plain SET: Check = %v", err)
	}
}

type propOnly struct{ g *mergeGraph }

func (p propOnly) Prop(vid uint64, prop uint16) (Value, error) { return p.g.Prop(vid, prop) }

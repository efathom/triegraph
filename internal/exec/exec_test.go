package exec

import (
	"math/rand"
	"sort"
	"testing"

	"triegraph/internal/index"
)

// mapSource serves adjacency cursors over an in-memory graph (test double
// for kv.Store-backed production source).
type mapSource struct {
	out map[uint64][]uint64
	in  map[uint64][]uint64
}

func newMapSource(edges [][2]uint64) *mapSource {
	s := &mapSource{out: map[uint64][]uint64{}, in: map[uint64][]uint64{}}
	for _, e := range edges {
		s.out[e[0]] = append(s.out[e[0]], e[1])
		s.in[e[1]] = append(s.in[e[1]], e[0])
	}
	for _, xs := range s.out {
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
	}
	for _, xs := range s.in {
		sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] })
	}
	return s
}

func (s *mapSource) Out(v uint64) index.Cursor { return index.NewSliceCursor(s.out[v]) }
func (s *mapSource) In(v uint64) index.Cursor  { return index.NewSliceCursor(s.in[v]) }

// The full triangle pipeline: scan a -> expand to b -> LTJ-bind c ->
// produce (a,b,c), verified against brute force.
func TestTrianglePipelineVsBruteForce(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	const n = 80
	var edges [][2]uint64
	var vids []uint64
	for i := uint64(0); i < n; i++ {
		vids = append(vids, i)
		for j := uint64(0); j < n; j++ {
			if i != j && r.Float64() < 0.05 {
				edges = append(edges, [2]uint64{i, j})
			}
		}
	}
	src := newMapSource(edges)

	// MATCH (a)-[]->(b)-[]->(c)-[]->(a) RETURN a,b,c
	scan := NewVertexScan("a", vids)
	exp := NewExpand(scan, src, "a", "b")
	ltj := NewLTJBind(exp, src, "b", "a", "c")
	prod := NewProduce(ltj, []string{"a", "b", "c"})
	defer prod.Close()

	got := 0
	for prod.Next() {
		_ = prod.Row()
		got++
	}

	want := 0
	for _, e1 := range edges {
		for _, e2 := range edges {
			if e1[1] != e2[0] {
				continue
			}
			for _, e3 := range edges {
				if e3[0] == e2[1] && e3[1] == e1[0] {
					want++
				}
			}
		}
	}
	if got != want {
		t.Fatalf("pipeline=%d brute=%d", got, want)
	}
}

// MATCH (a)-[]->(b) WHERE b % 2 == 0 RETURN b — scan/expand/filter/produce.
func TestScanExpandFilterProduce(t *testing.T) {
	edges := [][2]uint64{{1, 2}, {1, 3}, {1, 4}, {2, 4}}
	src := newMapSource(edges)

	scan := NewVertexScan("a", []uint64{1})
	exp := NewExpand(scan, src, "a", "b")
	filt := NewFilter(exp, func(r Row) bool { v, _ := r["b"].AsVID(); return v%2 == 0 })
	prod := NewProduce(filt, []string{"b"})
	defer prod.Close()

	var got []uint64
	for prod.Next() {
		got = append(got, vidOf(prod.Row()["b"]))
	}
	if len(got) != 2 || got[0] != 2 || got[1] != 4 {
		t.Fatalf("got %v want [2 4]", got)
	}
}

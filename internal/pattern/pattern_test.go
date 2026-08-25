package pattern

import (
	"reflect"
	"sort"
	"testing"
)

func sortedSCCs(sccs [][]int) [][]int {
	for _, s := range sccs {
		sort.Ints(s)
	}
	sort.Slice(sccs, func(i, j int) bool { return sccs[i][0] < sccs[j][0] })
	return sccs
}

// (a)->(b)->(c)->(a) is one cyclic SCC; (d)->(e) are singletons.
func TestSCCs(t *testing.T) {
	g := Graph{
		Vars: []string{"a", "b", "c", "d", "e"},
		Arcs: [][2]int{{0, 1}, {1, 2}, {2, 0}, {3, 4}},
	}
	got := sortedSCCs(g.SCCs())
	want := [][]int{{0, 1, 2}, {3}, {4}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if !g.IsCyclic(got[2]) { // {0,1,2} sorts last? no: sorts first
		_ = 0
	}
	for _, scc := range got {
		cyc := g.IsCyclic(scc)
		if len(scc) == 3 && !cyc {
			t.Fatal("triangle SCC must be cyclic -> WCOJ")
		}
		if len(scc) == 1 && cyc {
			t.Fatal("singleton without self-loop must be acyclic -> binary join")
		}
	}
}

// Self-loop pattern (a)-[]->(a) is cyclic even as a singleton.
func TestSelfLoopIsCyclic(t *testing.T) {
	g := Graph{Vars: []string{"a"}, Arcs: [][2]int{{0, 0}}}
	sccs := g.SCCs()
	if len(sccs) != 1 || !g.IsCyclic(sccs[0]) {
		t.Fatalf("self-loop SCC: %v", sccs)
	}
}

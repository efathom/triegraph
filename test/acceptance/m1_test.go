package acceptance

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"triegraph/internal/server"
)

// M1 exit gate, part 1: a cyclic pattern routes through LTJBind.
func TestExitGateCyclicPatternUsesLTJ(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	out, err := n.Explain(
		"MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) RETURN a.name")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "LTJIntersect") {
		t.Fatalf("EXPLAIN of a triangle does not use WCOJ:\n%s", out)
	}
}

// M1 exit gate, part 2: results match a brute-force evaluation of the same
// pattern over the same data (plan §1.2 rule 2).
//
// The comparison is over the ROWS, not over how many there are. A count
// check passes for a plan that drops a relationship, binds the wrong
// variable, or returns the right number of entirely wrong triangles — which
// is exactly the class of bug a brute-force gate exists to catch.
func TestExitGateTriangleMatchesBruteForce(t *testing.T) {
	n := open(t)
	edges, names, err := seedRandomGraph(n, 200, 2000)
	if err != nil {
		t.Fatal(err)
	}
	got := collectTriples(t, n,
		"MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(a) "+
			"RETURN a.name, b.name, c.name")
	want := bruteForceTriangles(edges, names)
	assertSameRows(t, got, want)
}

// The undirected form of the same pattern. An undirected relationship is
// the union of both adjacencies; running it as an out-edge silently returns
// a fraction of the matches (often none).
func TestExitGateUndirectedTriangleMatchesBruteForce(t *testing.T) {
	n := open(t)
	edges, names, err := seedRandomGraph(n, 120, 700)
	if err != nil {
		t.Fatal(err)
	}
	got := collectTriples(t, n,
		"MATCH (a:Person)-[:KNOWS]-(b:Person)-[:KNOWS]-(c:Person)-[:KNOWS]-(a) "+
			"RETURN a.name, b.name, c.name")
	want := bruteForceUndirectedTriangles(edges, names)
	assertSameRows(t, got, want)
}

// A pattern where a variable has two bound neighbours but the graph is
// acyclic. Both relationships have to constrain the answer.
func TestExitGateConvergingPatternKeepsEveryRelationship(t *testing.T) {
	n := open(t)
	edges, names, err := seedRandomGraph(n, 80, 400)
	if err != nil {
		t.Fatal(err)
	}
	got := collectTriples(t, n,
		"MATCH (x:Person)-[:KNOWS]->(y:Person)<-[:KNOWS]-(z:Person) "+
			"RETURN x.name, y.name, z.name")
	want := bruteForceConverging(edges, names)
	assertSameRows(t, got, want)
}

// A disconnected pattern is a cross product, not licence to drop a
// component.
func TestExitGateDisconnectedPatternIsACrossProduct(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	got := collectPairs(t, n, "MATCH (a:Person), (b:Person) RETURN a.name, b.name")
	if len(got) != 25 { // 5 Person vertices
		t.Fatalf("cross product returned %d rows, want 25", len(got))
	}
	for _, r := range got {
		if r[0] == "" || r[1] == "" {
			t.Fatalf("row %v has an unbound column", r)
		}
	}
}

// Results must not depend on whether a Tier-1 snapshot exists, or on when
// it was taken relative to the writes.
func TestExitGateSnapshotIsNotASourceOfTruth(t *testing.T) {
	n := open(t)
	edges, names, err := seedRandomGraph(n, 100, 500)
	if err != nil {
		t.Fatal(err)
	}
	const q = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name"
	before := collectPairs(t, n, q)

	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertSamePairs(t, collectPairs(t, n, q), before, "after the first rebuild")

	// Write onto vertices the snapshot already covers, then read again.
	extra, err := addEdges(n, names, 25)
	if err != nil {
		t.Fatal(err)
	}
	edges = append(edges, extra...)
	afterWrite := collectPairs(t, n, q)
	assertSamePairs(t, afterWrite, bruteForceEdges(edges, names), "after writing onto snapshotted vertices")

	// And a second rebuild must work at all, then still agree.
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatalf("second rebuild: %v", err)
	}
	assertSamePairs(t, collectPairs(t, n, q), afterWrite, "after the second rebuild")
}

// Two queries that differ only in a literal must not share an answer. The
// plan cache keys on the literal-stripped form, so this is the check that
// the literals are actually carried as parameters.
func TestExitGatePlanCacheDoesNotLeakLiterals(t *testing.T) {
	n := open(t)
	if err := n.Seed(seedSocialGraph); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"A", "B", "C", "D", "E"} {
		got := collectPairs(t, n,
			fmt.Sprintf("MATCH (p:Person) WHERE p.name = '%s' RETURN p.name, p.name", name))
		if len(got) != 1 || got[0][0] != name {
			t.Fatalf("WHERE p.name = %q returned %v", name, got)
		}
	}
}

func open(t *testing.T) *server.Node {
	t.Helper()
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func seedSocialGraph(w server.Writer) error {
	names := []string{"A", "B", "C", "D", "E"}
	vids := make([]uint64, len(names))
	for i, nm := range names {
		v, err := w.Vertex("Person", map[string]any{"name": nm})
		if err != nil {
			return err
		}
		vids[i] = v
	}
	// A triangle A->B->C->A plus a dangling D->E.
	for _, e := range [][2]int{{0, 1}, {1, 2}, {2, 0}, {3, 4}} {
		if err := w.Edge(vids[e[0]], "KNOWS", vids[e[1]]); err != nil {
			return err
		}
	}
	return nil
}

// seedRandomGraph writes vertices Person vertices and m random KNOWS edges,
// returning the edges and the vid->name map the brute force needs.
func seedRandomGraph(n *server.Node, vertices, m int) ([][2]uint64, map[uint64]string, error) {
	r := rand.New(rand.NewSource(7))
	var edges [][2]uint64
	names := map[uint64]string{}
	err := n.Seed(func(w server.Writer) error {
		vids := make([]uint64, vertices)
		for i := range vids {
			name := "P" + itoa(i)
			v, err := w.Vertex("Person", map[string]any{"name": name})
			if err != nil {
				return err
			}
			vids[i], names[v] = v, name
		}
		for i := 0; i < m; i++ {
			a, b := r.Intn(vertices), r.Intn(vertices)
			if a == b {
				continue // a self-loop is not a triangle
			}
			if err := w.Edge(vids[a], "KNOWS", vids[b]); err != nil {
				return err
			}
			edges = append(edges, [2]uint64{vids[a], vids[b]})
		}
		return nil
	})
	return edges, names, err
}

// addEdges writes more KNOWS edges between existing vertices.
func addEdges(n *server.Node, names map[uint64]string, m int) ([][2]uint64, error) {
	vids := make([]uint64, 0, len(names))
	for v := range names {
		vids = append(vids, v)
	}
	sort.Slice(vids, func(i, j int) bool { return vids[i] < vids[j] })
	r := rand.New(rand.NewSource(11))
	var added [][2]uint64
	err := n.Seed(func(w server.Writer) error {
		for i := 0; i < m; i++ {
			a, b := vids[r.Intn(len(vids))], vids[r.Intn(len(vids))]
			if a == b {
				continue
			}
			if err := w.Edge(a, "KNOWS", b); err != nil {
				return err
			}
			added = append(added, [2]uint64{a, b})
		}
		return nil
	})
	return added, err
}

// adjacency collapses parallel edges the way a Cursor does.
func adjacency(edges [][2]uint64) map[uint64]map[uint64]bool {
	adj := map[uint64]map[uint64]bool{}
	for _, e := range edges {
		if adj[e[0]] == nil {
			adj[e[0]] = map[uint64]bool{}
		}
		adj[e[0]][e[1]] = true
	}
	return adj
}

func bruteForceEdges(edges [][2]uint64, names map[uint64]string) [][]string {
	var out [][]string
	for a, ns := range adjacency(edges) {
		for b := range ns {
			out = append(out, []string{names[a], names[b]})
		}
	}
	return out
}

// bruteForceTriangles lists every directed 3-cycle as (a, b, c) name
// triples, once per distinct starting vertex — exactly what the engine
// emits.
func bruteForceTriangles(edges [][2]uint64, names map[uint64]string) [][]string {
	adj := adjacency(edges)
	var out [][]string
	for a, bs := range adj {
		for b := range bs {
			for c := range adj[b] {
				if adj[c][a] {
					out = append(out, []string{names[a], names[b], names[c]})
				}
			}
		}
	}
	return out
}

// bruteForceUndirectedTriangles is the same over the undirected closure,
// with Cypher's relationship uniqueness: the three legs must be three
// different edges, so a, b and c must be distinct vertices.
func bruteForceUndirectedTriangles(edges [][2]uint64, names map[uint64]string) [][]string {
	und := map[uint64]map[uint64]bool{}
	link := func(x, y uint64) {
		if und[x] == nil {
			und[x] = map[uint64]bool{}
		}
		und[x][y] = true
	}
	for _, e := range edges {
		link(e[0], e[1])
		link(e[1], e[0])
	}
	var out [][]string
	for a, bs := range und {
		for b := range bs {
			if b == a {
				continue
			}
			for c := range und[b] {
				if c == a || c == b {
					continue
				}
				if und[c][a] {
					out = append(out, []string{names[a], names[b], names[c]})
				}
			}
		}
	}
	return out
}

// bruteForceConverging lists (x, y, z) with x->y and z->y. Relationship
// uniqueness forbids x and z being the same vertex, because then both
// pattern relationships would be the same edge.
func bruteForceConverging(edges [][2]uint64, names map[uint64]string) [][]string {
	adj := adjacency(edges)
	in := map[uint64][]uint64{}
	for a, bs := range adj {
		for b := range bs {
			in[b] = append(in[b], a)
		}
	}
	var out [][]string
	for y, srcs := range in {
		for _, x := range srcs {
			for _, z := range srcs {
				if x == z {
					continue
				}
				out = append(out, []string{names[x], names[y], names[z]})
			}
		}
	}
	return out
}

func collectTriples(t *testing.T, n *server.Node, q string) [][]string {
	t.Helper()
	return collectStrings(t, n, q, 3)
}

func collectPairs(t *testing.T, n *server.Node, q string) [][]string {
	t.Helper()
	return collectStrings(t, n, q, 2)
}

func collectStrings(t *testing.T, n *server.Node, q string, cols int) [][]string {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer res.Close()
	var out [][]string
	for res.Next() {
		row := res.Row()
		if len(row) != cols {
			t.Fatalf("%s: row has %d columns, want %d", q, len(row), cols)
		}
		rec := make([]string, cols)
		for i, v := range row {
			s, ok := v.(string)
			if !ok {
				t.Fatalf("%s: column %d is %T (%v), want a string", q, i, v, v)
			}
			rec[i] = s
		}
		out = append(out, rec)
	}
	if err := res.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return out
}

func assertSameRows(t *testing.T, got, want [][]string) {
	t.Helper()
	gm, wm := tally(got), tally(want)
	if len(got) != len(want) {
		t.Errorf("engine returned %d rows, brute force %d", len(got), len(want))
	}
	for k, n := range wm {
		if gm[k] != n {
			t.Errorf("row %s: engine %d, brute force %d", k, gm[k], n)
		}
	}
	for k, n := range gm {
		if _, ok := wm[k]; !ok {
			t.Errorf("row %s: engine returned %d, brute force never produced it", k, n)
		}
	}
}

func assertSamePairs(t *testing.T, got, want [][]string, when string) {
	t.Helper()
	gm, wm := tally(got), tally(want)
	if len(gm) != len(wm) {
		t.Errorf("%s: %d distinct rows, want %d", when, len(gm), len(wm))
	}
	for k := range wm {
		if gm[k] == 0 {
			t.Errorf("%s: row %s is missing", when, k)
		}
	}
	for k := range gm {
		if wm[k] == 0 {
			t.Errorf("%s: row %s should not be there", when, k)
		}
	}
}

func tally(rows [][]string) map[string]int {
	out := map[string]int{}
	for _, r := range rows {
		out[strings.Join(r, "\x00")]++
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

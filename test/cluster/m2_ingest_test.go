package clustertest

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/ingest"
)

// socialGraph is the fixture: two communities with a few bridges, so
// placement has something to get right and the answer still spans both
// partitions.
type socialGraph struct {
	people int
	edges  [][2]uint64
	label  uint16
	etype  uint16
	nameID uint16
}

func buildSocialGraph(perSide int) *socialGraph {
	g := &socialGraph{people: perSide * 2}
	for c := 0; c < 2; c++ {
		base := c * perSide
		for i := 0; i < perSide; i++ {
			for _, d := range []int{1, 2, 3} {
				j := (i + d) % perSide
				g.edges = append(g.edges, [2]uint64{uint64(base + i), uint64(base + j)})
			}
		}
	}
	// Bridges, so the answer necessarily spans both partitions however the
	// placer decides.
	for i := 0; i < 4; i++ {
		g.edges = append(g.edges, [2]uint64{uint64(i), uint64(perSide + i)})
	}
	return g
}

func (g *socialGraph) nameOf(ext uint64) string { return fmt.Sprintf("p-%d", ext) }

// Vertices and Edges make socialGraph an ingest.Source.
func (g *socialGraph) Vertices(fn func(ingest.Vertex) error) error {
	for i := 0; i < g.people; i++ {
		err := fn(ingest.Vertex{
			Key:    ingest.ExtID{Label: g.label, ID: uint64(i)},
			Labels: []uint16{g.label},
			Props:  map[uint16]exec.Value{g.nameID: exec.Str(g.nameOf(uint64(i)))},
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *socialGraph) Edges(fn func(ingest.Edge) error) error {
	for _, e := range g.edges {
		err := fn(ingest.Edge{
			From: ingest.ExtID{Label: g.label, ID: e[0]},
			To:   ingest.ExtID{Label: g.label, ID: e[1]},
			Type: g.etype,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// registerSchema assigns the catalog ids on every node, as the loader would.
func (g *socialGraph) registerSchema(t *testing.T, c *Cluster) {
	t.Helper()
	for _, n := range c.Nodes() {
		cat, err := catalog.Open(n.Store(), 1)
		if err != nil {
			t.Fatalf("open catalog: %v", err)
		}
		if g.label, err = cat.EnsureLabel("Person"); err != nil {
			t.Fatalf("ensure label: %v", err)
		}
		if g.etype, err = cat.EnsureEdgeType("KNOWS"); err != nil {
			t.Fatalf("ensure edge type: %v", err)
		}
		if g.nameID, err = cat.EnsureProp("name"); err != nil {
			t.Fatalf("ensure property: %v", err)
		}
	}
}

// GATE: a graph loaded into a two-partition cluster reads back whole.
//
// This is the M2-4 exit criterion, and it is what would have caught the
// allocator bug: before Task 1 every vertex placed in partition 2 got a vid
// partition 1 claims, so reading it back returned a fraction of the graph
// with no error anywhere.
//
// Compared against the SOURCE, not against a single-partition load. A
// single-node reference would share the loader's own bugs — if the ingester
// dropped every edge of some shape, both sides would drop it and this would
// pass.
func TestAClusterLoadReadsBackWhole(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildSocialGraph(40)
	g.registerSchema(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	rep, err := ingest.Run(ctx, g, ingest.NewClusterTarget(c.Leader(1)),
		ingest.Options{BatchSize: 64})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	t.Logf("loaded %d vertices, %d edges, %d cut (%.1f%%), placement %v",
		rep.Vertices, rep.Edges, rep.CutEdges,
		100*float64(rep.CutEdges)/float64(rep.Edges), rep.Placement)

	if rep.Vertices != int64(g.people) {
		t.Fatalf("loaded %d vertices, source had %d", rep.Vertices, g.people)
	}
	if rep.Edges != int64(len(g.edges)) {
		t.Fatalf("loaded %d edges, source had %d", rep.Edges, len(g.edges))
	}
	// Both partitions must hold data, or the gate is a single-partition
	// test wearing a cluster's clothes.
	for pid, n := range rep.Placement {
		if n == 0 {
			t.Fatalf("partition %d received no vertices: %v", pid, rep.Placement)
		}
	}
	waitApplied(t, c)

	// Every vertex, by name — which exercises remote property reads on
	// whichever half the query was not planned on.
	rows := c.Query(t, p, 1, true, "MATCH (a:Person) RETURN a, a.name")
	if len(rows) != g.people {
		t.Errorf("scanned %d vertices, loaded %d — an anchor scan is missing a partition",
			len(rows), g.people)
	}
	seen := map[string]bool{}
	for _, r := range rows {
		name, ok := r[1].(string)
		if !ok {
			t.Fatalf("a.name for vertex %v is %#v, want a string", r[0], r[1])
		}
		seen[name] = true
	}
	for i := 0; i < g.people; i++ {
		if !seen[g.nameOf(uint64(i))] {
			t.Errorf("vertex %q was loaded but did not come back", g.nameOf(uint64(i)))
		}
	}

	// Every edge, as a one-hop expansion, compared by NAME — internal vids
	// are the loader's to choose, so the source cannot predict them.
	got := map[[2]string]int{}
	for _, r := range c.Query(t, p, 1, true,
		"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name") {
		from, ok1 := r[0].(string)
		to, ok2 := r[1].(string)
		if !ok1 || !ok2 {
			t.Fatalf("expansion row %v is not a pair of names", r)
		}
		got[[2]string{from, to}]++
	}
	want := map[[2]string]int{}
	for _, e := range g.edges {
		want[[2]string{g.nameOf(e[0]), g.nameOf(e[1])}]++
	}
	diffNamed(t, want, got)
}

// GATE: placement beats hashing on a graph with communities.
//
// Without this the loader could place round-robin, pass every correctness
// gate, and quietly make every traversal a network hop.
func TestClusterLoadPlacementBeatsHashing(t *testing.T) {
	c, _ := expandCluster(t, 2)
	g := buildSocialGraph(40)
	g.registerSchema(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	rep, err := ingest.Run(ctx, g, ingest.NewClusterTarget(c.Leader(1)),
		ingest.Options{BatchSize: 64})
	if err != nil {
		t.Fatal(err)
	}

	// Hashing this fixture cuts about half the edges: the two communities
	// are contiguous id ranges and `id % 2` interleaves them.
	var hashCut int
	for _, e := range g.edges {
		if e[0]%2 != e[1]%2 {
			hashCut++
		}
	}
	frac := float64(rep.CutEdges) / float64(rep.Edges)
	hashFrac := float64(hashCut) / float64(len(g.edges))
	t.Logf("cut fraction: placement %.3f, hash %.3f", frac, hashFrac)
	if frac >= hashFrac {
		t.Errorf("placement cut %.3f of edges, hashing cuts %.3f; "+
			"the planning pass is not earning its second read of the edges",
			frac, hashFrac)
	}
}

// diffNamed reports what went missing and what appeared, by name.
func diffNamed(t *testing.T, want, got map[[2]string]int) {
	t.Helper()
	var missing, extra []string
	for k, n := range want {
		if got[k] < n {
			missing = append(missing, fmt.Sprintf("%s->%s (want %d, got %d)", k[0], k[1], n, got[k]))
		}
	}
	for k, n := range got {
		if want[k] < n {
			extra = append(extra, fmt.Sprintf("%s->%s (want %d, got %d)", k[0], k[1], want[k], n))
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 {
		t.Errorf("%d edges missing after a cluster load (a placement or "+
			"allocation bug looks exactly like this): %v", len(missing), truncate(missing))
	}
	if len(extra) > 0 {
		t.Errorf("%d edges present that were never loaded: %v", len(extra), truncate(extra))
	}
}

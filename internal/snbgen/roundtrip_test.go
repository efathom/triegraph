package snbgen

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"triegraph/internal/ldbc"
	"triegraph/internal/server"
)

func loadInto(t *testing.T, scale float64) *server.Node {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ds")
	if _, err := Generate(Options{Dir: dir, Scale: scale, Seed: 42}); err != nil {
		t.Fatal(err)
	}
	return loadDir(t, dir)
}

func loadDir(t *testing.T, dir string) *server.Node {
	t.Helper()
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if _, err := ldbc.Load(dir, n, ldbc.Options{BatchSize: 5000}); err != nil {
		t.Fatal(err)
	}
	return n
}

// emitOnly writes just the named files into a fresh directory.
// internal/ldbc skips a file it does not find, so the result loads as a
// graph holding only those entities -- which is how a test can use a full
// SF1 person population without also generating three million messages.
func emitOnly(t *testing.T, scale float64, kinds []Kind, prefixes []string) string {
	t.Helper()
	dir := t.TempDir()
	c := counts(scale)
	for _, k := range kinds {
		writeTestFile(t, filepath.Join(dir, vertexPrefixes[k]+".csv"),
			func(w *writer, _ *rand.Rand) (int64, error) {
				return writeVertexFile(w, k, c, DefaultSeed)
			})
	}
	for _, p := range prefixes {
		for _, s := range edgeSpecs {
			if s.Prefix != p {
				continue
			}
			writeTestFile(t, filepath.Join(dir, s.Prefix+".csv"),
				func(w *writer, r *rand.Rand) (int64, error) {
					return writeEdgeFile(w, s, c, DefaultSeed, r)
				})
		}
	}
	return dir
}

func writeTestFile(t *testing.T, path string, run func(*writer, *rand.Rand) (int64, error)) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	w := newWriter(f)
	if _, err := run(w, rand.New(rand.NewPCG(DefaultSeed, 1))); err != nil {
		t.Fatal(err)
	}
	if err := w.end(); err != nil {
		t.Fatal(err)
	}
}

// The round trip is the gate that the emitted headers, delimiters and id
// columns are the ones internal/ldbc parses. Comparing counts both ways
// catches drift on either side: every endpoint exists in a vertex file,
// so the loader mints no stubs and the totals must agree exactly.
func TestGeneratedDatasetLoadsWithMatchingCounts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ds")
	stats, err := Generate(Options{Dir: dir, Scale: 0.002, Seed: 42})
	if err != nil {
		t.Fatal(err)
	}
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	rep, err := ldbc.Load(dir, n, ldbc.Options{BatchSize: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Vertices != stats.Vertices {
		t.Errorf("loaded %d vertices, generated %d", rep.Vertices, stats.Vertices)
	}
	if rep.Edges != stats.Edges {
		t.Errorf("loaded %d edges, generated %d", rep.Edges, stats.Edges)
	}
}

// A dataset that loads but answers nothing is worthless. These are the
// bench query shapes that reach the derived labels (:City, :Company) and
// the two-hop patterns; each must return rows.
func TestBenchQueryShapesReturnRows(t *testing.T) {
	n := loadInto(t, 0.005)
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Post) RETURN f.firstName LIMIT 5`,
		`MATCH (p:Person)-[:KNOWS]->(f:Person)-[:IS_LOCATED_IN]->(c:City) RETURN c.name LIMIT 5`,
		`MATCH (p:Person)-[:KNOWS]->(f:Person)-[:WORK_AT]->(o:Company) RETURN o.name LIMIT 5`,
		`MATCH (c:Comment)-[:REPLY_OF]->(m:Post) RETURN c.creationDate AS d ORDER BY d DESC LIMIT 5`,
		`MATCH (m:Post)-[:HAS_TAG]->(t:Tag) RETURN t.name AS tag, count(*) AS posts ORDER BY posts DESC LIMIT 5`,
	} {
		res, err := n.Run(context.Background(), q, nil)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rows := 0
		for res.Next() {
			rows++
		}
		err = res.Err()
		res.Close()
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if rows == 0 {
			t.Errorf("no rows: %s", q)
		}
	}
}

// The degree skew must survive into the loaded graph, not just the
// sampler: a uniform friendship graph would make every measured
// expansion cost the same.
func TestKnowsDegreeIsSkewedInTheLoadedGraph(t *testing.T) {
	// Only the person and friendship files, so a full SF1 person
	// population costs nothing: eleven thousand degrees make a p99 that
	// means something, where the two hundred persons of a tiny full
	// dataset would not.
	n := loadDir(t, emitOnly(t, 1, []Kind{Person}, []string{"person_knows_person_0_0"}))
	res, err := n.Run(context.Background(),
		`MATCH (p:Person)-[:KNOWS]->(f:Person) RETURN p AS person, count(*) AS deg ORDER BY deg DESC`, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	col := -1
	for i, name := range res.Columns() {
		if name == "deg" {
			col = i
		}
	}
	if col < 0 {
		t.Fatalf("no deg column in %v", res.Columns())
	}
	var degs []int64
	for res.Next() {
		v, ok := res.Row()[col].(int64)
		if !ok {
			t.Fatalf("deg is %T, not an int64", res.Row()[col])
		}
		degs = append(degs, v)
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if len(degs) < 100 {
		t.Fatalf("only %d persons have friends", len(degs))
	}
	// degs is ordered descending, so index i is the (i/len)th quantile
	// from the top.
	p99, p50 := degs[len(degs)/100], degs[len(degs)/2]
	if p50 < 1 {
		p50 = 1
	}
	if float64(p99)/float64(p50) < 4 {
		t.Errorf("KNOWS degree p99/p50 = %d/%d, want a ratio above 4", p99, p50)
	}
}

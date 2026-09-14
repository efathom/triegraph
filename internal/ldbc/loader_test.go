package ldbc

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

// The miniature dataset in testdata mirrors the SF10 file layout: pipe
// separated, one header line, `id` first, `_id` suffixes on foreign keys.
func TestLoadMiniDataset(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	rep, err := Load("testdata", n, Options{BatchSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Vertices == 0 || rep.Edges == 0 {
		t.Fatalf("loaded %d vertices and %d edges", rep.Vertices, rep.Edges)
	}

	res, err := n.Run(context.Background(),
		"MATCH (p:Person)-[:KNOWS]->(f:Person) RETURN p.firstName, f.firstName", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if rows == 0 {
		t.Error("no KNOWS edges queryable after load")
	}
}

// External LDBC ids are 64-bit and sparse; they must map to internal vids
// through the dictionary, and the same external id must resolve twice to
// the same vertex.
func TestExternalIDMappingIsStable(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	l := New(n)
	a, err := l.Resolve("Person", 933)
	if err != nil {
		t.Fatal(err)
	}
	b, err := l.Resolve("Person", 933)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("external id 933 mapped to %d then %d", a, b)
	}
	c, err := l.Resolve("Person", 934)
	if err != nil {
		t.Fatal(err)
	}
	if c == a {
		t.Error("distinct external ids collided")
	}
}

// A malformed row must name the file and line, not fail anonymously
// thousands of rows into an SF10 load.
func TestMalformedRowIsReportedWithPosition(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	_, err = Load("testdata/malformed", n, Options{BatchSize: 4})
	if err == nil {
		t.Fatal("malformed dataset loaded without error")
	}
	if !strings.Contains(err.Error(), "person_0_0.csv") || !strings.Contains(err.Error(), "line 3") {
		t.Errorf("error %q does not locate the bad row", err)
	}
}

// LDBC folds several entity types into one file and distinguishes them with
// a `type` column. The Interactive reads match on those types
// (`MATCH (c:Country)`), so the loader has to turn the column into a label.
func TestLoadDerivesLabelsFromTypeColumn(t *testing.T) {
	n := loadFixture(t)
	for label, want := range map[string]int{"City": 1, "Country": 1, "Continent": 1, "Place": 3} {
		got := countRows(t, n, "MATCH (x:"+label+") RETURN x")
		if got != want {
			t.Errorf("MATCH (x:%s) returned %d rows, want %d", label, got, want)
		}
	}
}

// A numeric column stored as text compares as text: "9" > "100". The
// loader has to store it as a number.
func TestLoadStoresNumericColumnsAsNumbers(t *testing.T) {
	n := loadFixture(t)
	got := countRows(t, n, "MATCH (p:Post) WHERE p.length > 50 RETURN p")
	if got != 1 {
		t.Errorf("posts longer than 50 = %d, want 1 (length must be numeric)", got)
	}
}

// Dates are normalized to the same fixed-width layout Bolt temporal
// parameters decode to, so a driver-supplied date and a loaded one compare.
func TestLoadNormalizesDateTimes(t *testing.T) {
	n := loadFixture(t)
	got := countRows(t, n,
		"MATCH (p:Post) WHERE p.creationDate < '2010-03-18T00:00:00.000+0000' RETURN p")
	if got != 1 {
		t.Errorf("posts before 2010-03-18 = %d, want 1", got)
	}
}

// An id that appears only in an edge file still has to become a real,
// matchable vertex — otherwise the edge points at nothing.
func TestLoadCreatesEndpointsSeenOnlyInEdges(t *testing.T) {
	n := loadFixture(t)
	// person_0_0.csv holds 933-935; 936 appears only as a KNOWS endpoint.
	if got := countRows(t, n, "MATCH (p:Person) RETURN p"); got != 4 {
		t.Errorf("Person count = %d, want 4 including the edge-only endpoint 936", got)
	}
	// And the edge to it must actually be traversable.
	if got := countRows(t, n,
		"MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.firstName = 'Carol' RETURN b"); got != 1 {
		t.Errorf("Carol's KNOWS edges = %d, want 1", got)
	}
}

func loadFixture(t *testing.T) *server.Node {
	t.Helper()
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if _, err := Load("testdata", n, Options{BatchSize: 8}); err != nil {
		t.Fatal(err)
	}
	return n
}

func countRows(t *testing.T, n *server.Node, q string) int {
	t.Helper()
	res, err := n.Run(context.Background(), q, nil)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
	}
	if err := res.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return rows
}

// A row-count batch alone cannot respect Badger's transaction ceiling:
// 10,000 Tags fit and 10,000 Posts with real bodies do not, and the
// difference arrives as "Txn is too big to fit into one request" partway
// through a load that had been running for an hour.
//
// The fixture is one file of large-bodied Posts, big enough that a
// 10,000-row batch would exceed the ceiling if the budget did not cut it
// short first.
func TestALargeValuedFileLoadsAtTheDefaultBatchSize(t *testing.T) {
	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("id|content|length\n")
	body := strings.Repeat("x", 2000)
	const rows = 12000
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&b, "%d|%s|%d\n", i, body, len(body))
	}
	if err := os.WriteFile(filepath.Join(dir, "post_0_0.csv"), []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	rep, err := Load(dir, n, Options{BatchSize: 10_000})
	if err != nil {
		t.Fatalf("loading %d rows of %d-byte values: %v", rows, len(body), err)
	}
	if rep.Vertices != rows {
		t.Errorf("loaded %d vertices, want %d", rep.Vertices, rows)
	}
}

// The LDBC Interactive complex reads all seed on `person.id = $personId`.
// LDBC's `id` is a property of the entity, not an engine-internal vertex
// id, so it has to be readable as one: the loader parsed the column to
// resolve vids and then dropped it, which left every IC-shaped query
// with no way to name a starting vertex and made them unseeded scans
// over the whole label.
func TestExternalIDIsReadableAsAProperty(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if _, err := Load("testdata", n, Options{BatchSize: 8}); err != nil {
		t.Fatal(err)
	}

	// 933 is the first person in the fixture.
	res, err := n.Run(context.Background(),
		"MATCH (p:Person) WHERE p.id = $personId RETURN p.firstName AS name",
		map[string]any{"personId": int64(933)})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	var names []string
	for res.Next() {
		s, ok := res.Row()[0].(string)
		if !ok {
			t.Fatalf("firstName is %T, not a string", res.Row()[0])
		}
		names = append(names, s)
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if len(names) != 1 || names[0] != "Alice" {
		t.Fatalf("seeding on p.id = 933 returned %v, want [Alice]", names)
	}
}

// The id must be stored as an integer, not as the raw text LDBC ships:
// against a string, `WHERE p.id = 933` compares an int to a string and
// silently matches nothing, and an ordering on it would put 9 after 100.
func TestExternalIDIsStoredAsAnInteger(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if _, err := Load("testdata", n, Options{BatchSize: 8}); err != nil {
		t.Fatal(err)
	}
	res, err := n.Run(context.Background(),
		"MATCH (p:Person) WHERE p.id > $lo RETURN p.id AS id ORDER BY id ASC",
		map[string]any{"lo": int64(932)})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	var ids []int64
	for res.Next() {
		v, ok := res.Row()[0].(int64)
		if !ok {
			t.Fatalf("id is %T, not an int64", res.Row()[0])
		}
		ids = append(ids, v)
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if len(ids) < 3 || ids[0] != 933 {
		t.Fatalf("ids = %v, want them ascending from 933", ids)
	}
}

// Every entity file carries an id column, not just Person: IC7 and IC8
// seed on a message author but return message ids, and a Forum or Tag id
// is what a follow-up query names.
func TestExternalIDIsStoredForEveryEntity(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if _, err := Load("testdata", n, Options{BatchSize: 8}); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"Person", "Post", "Place"} {
		res, err := n.Run(context.Background(),
			"MATCH (v:"+label+") WHERE v.id > $lo RETURN v.id AS id",
			map[string]any{"lo": int64(-1)})
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		rows := 0
		for res.Next() {
			rows++
		}
		err = res.Err()
		res.Close()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if rows == 0 {
			t.Errorf("no %s carries an id property", label)
		}
	}
}

// A missing input directory must be an error, not an empty load. Every
// vertex file is optional -- a dataset may legitimately omit one -- so
// with no directory at all the loader found nothing to open and reported
// success with zero rows. A benchmark then ran against an empty store
// and printed numbers for it.
func TestAMissingInputDirectoryIsAnError(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if _, err := Load(filepath.Join(t.TempDir(), "does-not-exist"), n, Options{}); err == nil {
		t.Fatal("loading from a directory that does not exist reported success")
	}
}

// The pipelined edge phase must produce EXACTLY what the serial one did:
// the same rows, and the same per-edge-type counters. The counters are
// the part that can go wrong -- they are tallied across workers and
// applied once at the end, and an off-by-a-batch there is invisible to
// every query and visible only to the cost model, which would then pick
// anchors from wrong numbers without ever complaining.
func TestPipelinedLoadMatchesSerialExactly(t *testing.T) {
	load := func(workers int) (map[string][]byte, map[uint16]uint64) {
		n, err := server.Open(server.Options{InMemory: true, PID: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Close() }()
		if _, err := Load("testdata", n, Options{BatchSize: 3, Workers: workers}); err != nil {
			t.Fatal(err)
		}
		rows := map[string][]byte{}
		counts := map[uint16]uint64{}
		if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
			if err := x.ScanPrefix(kv.PartitionPrefix(1), func(k, v []byte) error {
				rows[string(k)] = append([]byte(nil), v...)
				return nil
			}); err != nil {
				return err
			}
			return x.ForEachEdgeTypeCount(1, func(et uint16, c uint64) error {
				counts[et] = c
				return nil
			})
		}); err != nil {
			t.Fatal(err)
		}
		return rows, counts
	}
	serialRows, serialCounts := load(1)
	pipeRows, pipeCounts := load(4)

	if len(serialRows) != len(pipeRows) {
		t.Fatalf("serial wrote %d rows, pipelined %d", len(serialRows), len(pipeRows))
	}
	for k, v := range serialRows {
		if got, ok := pipeRows[k]; !ok || string(got) != string(v) {
			t.Errorf("row %x differs: serial %x, pipelined %x", k, v, got)
		}
	}
	if len(serialCounts) == 0 {
		t.Fatal("no edge-type counters were written")
	}
	for et, c := range serialCounts {
		if pipeCounts[et] != c {
			t.Errorf("edge type %d counter: serial %d, pipelined %d", et, c, pipeCounts[et])
		}
	}
}

// Loading the same files twice must resolve every id to the vertex it
// already has. The pipelined vertex phase assigns vids before it looks,
// so a repeated id is the one case where the vid it chose goes unused --
// and where forgetting to look would double every vertex.
func TestReloadResolvesToExistingVertices(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	snapshot := func() map[string][]byte {
		rows := map[string][]byte{}
		err := n.Store().ViewAt(0, func(x *kv.Txn) error {
			return x.ScanPrefix(kv.PartitionPrefix(1), func(k, v []byte) error {
				if string(k) == string(kv.NextVertexIDKey(1)) {
					return nil // the only row a reload may move
				}
				rows[string(k)] = append([]byte(nil), v...)
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	if _, err := Load("testdata", n, Options{BatchSize: 3}); err != nil {
		t.Fatal(err)
	}
	before := snapshot()
	if _, err := Load("testdata", n, Options{BatchSize: 3}); err != nil {
		t.Fatal(err)
	}
	after := snapshot()
	if len(before) != len(after) {
		t.Fatalf("reload changed the row count: %d -> %d", len(before), len(after))
	}
	for k, v := range before {
		if got, ok := after[k]; !ok || string(got) != string(v) {
			t.Errorf("row %x changed on reload: %x -> %x", k, v, got)
		}
	}
}

// writeNPY writes a rows×dims float32 array whose row i is [i, i+0.5, ...].
func writeNPY(t *testing.T, path string, rows, dims int) {
	t.Helper()
	data := make([]byte, 0, rows*dims*4)
	for i := 0; i < rows; i++ {
		for d := 0; d < dims; d++ {
			data = binary.LittleEndian.AppendUint32(data, math.Float32bits(float32(i)+float32(d)*0.5))
		}
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := features.WriteNPY(f, exec.VecFP32, rows, dims, data); err != nil {
		t.Fatal(err)
	}
}

// A label's feature file is stored row by row as a vector property, in
// CSV order; a row count that does not match is a failed load.
func TestLoadStoresFeatureRowsAsVectorProperties(t *testing.T) {
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	path := filepath.Join(t.TempDir(), "person.npy")
	writeNPY(t, path, 3, 4) // person_0_0.csv has 3 rows
	if _, err := Load("testdata", n, Options{BatchSize: 8, Features: map[string]string{"Person": path}}); err != nil {
		t.Fatal(err)
	}
	// 933 is the first person in the fixture, so it holds row 0.
	l := New(n)
	vid, err := l.Resolve("Person", 933)
	if err != nil {
		t.Fatal(err)
	}
	prop, ok := n.Catalog().PropID(FeatureProp)
	if !ok {
		t.Fatal("no emb property")
	}
	var val exec.Value
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		b, err := x.Get(kv.VertexPropKey(1, vid, prop))
		if err != nil {
			return err
		}
		val, err = exec.DecodeValue(b)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	dt, dims, data, ok := val.AsVector()
	if !ok || dt != exec.VecFP32 || dims != 4 {
		t.Fatalf("emb = %v (%v %d)", val, dt, dims)
	}
	if f := math.Float32frombits(binary.LittleEndian.Uint32(data[4:8])); f != 0.5 {
		t.Errorf("row 0 element 1 = %v, want 0.5", f)
	}

	short := filepath.Join(t.TempDir(), "short.npy")
	writeNPY(t, short, 2, 4)
	n2, _ := server.Open(server.Options{InMemory: true, PID: 1})
	defer func() { _ = n2.Close() }()
	if _, err := Load("testdata", n2, Options{BatchSize: 8, Features: map[string]string{"Person": short}}); err == nil {
		t.Error("a feature file with fewer rows than the CSV loaded")
	}
	long := filepath.Join(t.TempDir(), "long.npy")
	writeNPY(t, long, 4, 4)
	n3, _ := server.Open(server.Options{InMemory: true, PID: 1})
	defer func() { _ = n3.Close() }()
	if _, err := Load("testdata", n3, Options{BatchSize: 8, Features: map[string]string{"Person": long}}); err == nil {
		t.Error("a feature file with more rows than the CSV loaded")
	}
}

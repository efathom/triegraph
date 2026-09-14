package snbgen

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/features"
)

func digest(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func fileNames(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(ents))
	for _, e := range ents {
		out = append(out, e.Name())
	}
	return out
}

// Two integers must reproduce a dataset exactly, or a measurement cannot
// be repeated and a bug cannot be re-triggered.
func TestSameSeedProducesIdenticalBytes(t *testing.T) {
	a := filepath.Join(t.TempDir(), "a")
	b := filepath.Join(t.TempDir(), "b")
	s1, err := Generate(Options{Dir: a, Scale: 0.002, Seed: 42})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := Generate(Options{Dir: b, Scale: 0.002, Seed: 42})
	if err != nil {
		t.Fatal(err)
	}
	if s1.Vertices != s2.Vertices || s1.Edges != s2.Edges || s1.Bytes != s2.Bytes {
		t.Errorf("stats differ: %+v vs %+v", s1, s2)
	}
	names := fileNames(t, a)
	if len(names) == 0 {
		t.Fatal("no files emitted")
	}
	for _, name := range names {
		if digest(t, filepath.Join(a, name)) != digest(t, filepath.Join(b, name)) {
			t.Errorf("%s differs between runs with the same seed", name)
		}
	}
}

func TestDifferentSeedProducesDifferentData(t *testing.T) {
	a := filepath.Join(t.TempDir(), "a")
	b := filepath.Join(t.TempDir(), "b")
	if _, err := Generate(Options{Dir: a, Scale: 0.002, Seed: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := Generate(Options{Dir: b, Scale: 0.002, Seed: 2}); err != nil {
		t.Fatal(err)
	}
	if digest(t, filepath.Join(a, "person_0_0.csv")) == digest(t, filepath.Join(b, "person_0_0.csv")) {
		t.Error("the seed is not reaching the data")
	}
}

// An interrupted generation must not leave a directory that loads as if
// it were whole: the failure would surface as a graph missing a third of
// its edges, with nothing to say so.
func TestAFailedRunLeavesNoDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	if _, err := Generate(Options{Dir: dir, Scale: -1}); err == nil {
		t.Fatal("expected an error for a negative scale")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("output directory exists after a failed run: %v", err)
	}
	ents, err := os.ReadDir(filepath.Dir(dir))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		t.Errorf("a partial directory was left behind: %s", e.Name())
	}
}

// Every file internal/ldbc looks for must be present, or a label the
// bench queries name is silently empty.
func TestEveryFileTheLoaderReadsIsEmitted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	if _, err := Generate(Options{Dir: dir, Scale: 0.002, Seed: 42}); err != nil {
		t.Fatal(err)
	}
	want := append(append([]string{}, vertexPrefixes[:]...), edgePrefixes()...)
	for _, p := range want {
		if p == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, p+".csv")); err != nil {
			t.Errorf("missing %s.csv", p)
		}
	}
}

// Stats must count what is in the files, not what was requested: the
// round-trip test compares them against the loader's own totals.
func TestStatsMatchTheEmittedRows(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	st, err := Generate(Options{Dir: dir, Scale: 0.002, Seed: 42})
	if err != nil {
		t.Fatal(err)
	}
	var vertices, edges int64
	for _, p := range vertexPrefixes {
		if p == "" {
			continue
		}
		vertices += dataLines(t, filepath.Join(dir, p+".csv"))
	}
	for _, p := range edgePrefixes() {
		edges += dataLines(t, filepath.Join(dir, p+".csv"))
	}
	if st.Vertices != vertices {
		t.Errorf("Stats.Vertices = %d, files hold %d", st.Vertices, vertices)
	}
	if st.Edges != edges {
		t.Errorf("Stats.Edges = %d, files hold %d", st.Edges, edges)
	}
}

func dataLines(t *testing.T, path string) int64 {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, c := range b {
		if c == '\n' {
			n++
		}
	}
	return n - 1 // the header
}

// --features writes one .npy per vertex file, with a row per vertex, that
// the features package reads back.
func TestGenerateWritesFeatureFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	st, err := Generate(Options{Dir: dir, Scale: 0.001, Features: 8, Jobs: 2})
	if err != nil {
		t.Fatal(err)
	}
	c := counts(0.001)
	for k := Kind(0); k < numKinds; k++ {
		f, err := os.Open(filepath.Join(dir, vertexPrefixes[k]+"_features.npy"))
		if err != nil {
			t.Fatal(err)
		}
		dt, rows, dims, data, err := features.ReadNPY(f)
		_ = f.Close()
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		if dt != exec.VecFP32 || int64(rows) != c.Of(k) || dims != 8 || len(data) != rows*8*4 {
			t.Errorf("%s: %v %d×%d, want fp32 %d×8", k, dt, rows, dims, c.Of(k))
		}
	}
	if st.Vertices == 0 {
		t.Error("no vertices counted")
	}
}

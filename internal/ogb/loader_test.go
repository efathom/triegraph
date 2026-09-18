package ogb

import (
	"bytes"
	"compress/gzip"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

func openNode(t *testing.T) *server.Node {
	t.Helper()
	n, err := server.Open(server.Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// outNeighbours lists v's CO_PURCHASED out-neighbours through the store.
func outNeighbours(t *testing.T, n *server.Node, v uint64) []uint64 {
	t.Helper()
	eid, _ := n.Catalog().EdgeTypeID(EdgeCoPurchased)
	c, err := n.Store().NewAdjCursor(0, 1, v, eid)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var out []uint64
	for !c.AtEnd() {
		out = append(out, c.Key())
		c.Next()
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLoadFixtureBothDirectionsAndProperties(t *testing.T) {
	n := openNode(t)
	rep, err := Load("testdata", n, Options{BatchSize: 4, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Vertices != 6 || rep.Edges != 7 {
		t.Fatalf("report = %+v, want 6 vertices, 7 edges", rep)
	}
	if rep.SnapshotEdges != 13 {
		// 6 undirected edges become 12 out-rows; the self-loop 5-5 is one.
		t.Errorf("snapshot has %d out-edges, want 13", rep.SnapshotEdges)
	}
	// vid = id + 1. Node 2's neighbours are 0, 1, 3 → vids 1, 2, 4.
	if got := outNeighbours(t, n, 3); len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 4 {
		t.Errorf("out(3) = %v, want [1 2 4]", got)
	}
	if got := outNeighbours(t, n, 1); len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Errorf("out(1) = %v, want [2 3] (the reverse of 0-1 and 0-2)", got)
	}
	if got := outNeighbours(t, n, 6); len(got) != 2 || got[0] != 5 || got[1] != 6 {
		t.Errorf("out(6) = %v, want [5 6] (4-5 reversed, and the self-loop once)", got)
	}
	// Properties.
	emb, _ := n.Catalog().PropID(PropEmb)
	lbl, _ := n.Catalog().PropID(PropLabel)
	get := func(vid uint64, prop uint16) exec.Value {
		var v exec.Value
		if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
			b, err := x.Get(kv.VertexPropKey(1, vid, prop))
			if err != nil {
				return err
			}
			v, err = exec.DecodeValue(b)
			return err
		}); err != nil {
			t.Fatalf("vid %d prop %d: %v", vid, prop, err)
		}
		return v
	}
	dt, dims, data, ok := get(4, emb).AsVector() // node 3
	if !ok || dt != exec.VecFP32 || dims != Dims {
		t.Fatalf("emb of vid 4 = %v %d", dt, dims)
	}
	if f := math.Float32frombits(uint32(data[4]) | uint32(data[5])<<8 | uint32(data[6])<<16 | uint32(data[7])<<24); f != 1.5 {
		t.Errorf("emb[1] of node 3 = %v, want 1.5", f)
	}
	if l, _ := get(3, lbl).AsInt(); l != 2 {
		t.Errorf("label of node 2 = %d, want 2", l)
	}
	if l, _ := get(4, lbl).AsInt(); l != -1 {
		t.Errorf("label of node 3 (missing) = %d, want -1", l)
	}
	// The per-type counter agrees with the snapshot: 13 out-rows.
	if got := edgeTypeCount(t, n); got != 13 {
		t.Errorf("CO_PURCHASED counter = %d after the first load, want 13", got)
	}
	// A second load changes nothing, the counter included (the deferred
	// bumps are applied once at the end; a re-run must not add them again).
	rep2, err := Load("testdata", n, Options{BatchSize: 4})
	if err != nil || rep2.Vertices != 6 || rep2.Edges != 7 || rep2.SnapshotEdges != 13 {
		t.Errorf("reload: %+v, %v", rep2, err)
	}
	if got := edgeTypeCount(t, n); got != 13 {
		t.Errorf("CO_PURCHASED counter = %d after the reload, want 13", got)
	}
}

// edgeTypeCount reads the CO_PURCHASED per-type counter.
func edgeTypeCount(t *testing.T, n *server.Node) uint64 {
	t.Helper()
	eid, ok := n.Catalog().EdgeTypeID(EdgeCoPurchased)
	if !ok {
		t.Fatal("no CO_PURCHASED edge type")
	}
	var got uint64
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		return x.ForEachEdgeTypeCount(1, func(et uint16, c uint64) error {
			if et == eid {
				got = c
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestLoadRefusesCountMismatch(t *testing.T) {
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw")
	if err := os.MkdirAll(raw, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"edge", "node-feat", "node-label", "num-edge-list"} {
		b, err := os.ReadFile(filepath.Join("testdata", "raw", f+".csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(raw, f+".csv.gz"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeGZ(t, filepath.Join(raw, "num-node-list.csv.gz"), "7\n") // the file says 6 rows
	n := openNode(t)
	_, err := Load(dir, n, Options{})
	if err == nil || !errors.Is(err, ErrCountMismatch) {
		t.Fatalf("got %v, want ErrCountMismatch", err)
	}
}

func TestLoadRefusesWrongDims(t *testing.T) {
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw")
	if err := os.MkdirAll(raw, 0o755); err != nil {
		t.Fatal(err)
	}
	writeGZ(t, filepath.Join(raw, "node-feat.csv.gz"), "1,2,3\n")
	writeGZ(t, filepath.Join(raw, "node-label.csv.gz"), "0\n")
	writeGZ(t, filepath.Join(raw, "edge.csv.gz"), "")
	writeGZ(t, filepath.Join(raw, "num-node-list.csv.gz"), "1\n")
	writeGZ(t, filepath.Join(raw, "num-edge-list.csv.gz"), "0\n")
	n := openNode(t)
	if _, err := Load(dir, n, Options{}); err == nil {
		t.Fatal("a 3-dim feature line loaded")
	}
}

// TestLoadRefusesATruncatedLabelStream guards against treating a real
// read/gzip failure on node-label.csv.gz as end-of-file: that would
// silently write -1 for the cut-off node and every node after it instead
// of failing the load.
func TestLoadRefusesATruncatedLabelStream(t *testing.T) {
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw")
	if err := os.MkdirAll(raw, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"edge", "node-feat", "num-node-list", "num-edge-list"} {
		b, err := os.ReadFile(filepath.Join("testdata", "raw", f+".csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(raw, f+".csv.gz"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	for _, l := range []string{"0", "1", "2", "", "4", "5"} {
		if _, err := w.Write([]byte(l + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	truncated := buf.Bytes()[:20] // cut off mid gzip member
	if err := os.WriteFile(filepath.Join(raw, "node-label.csv.gz"), truncated, 0o644); err != nil {
		t.Fatal(err)
	}
	n := openNode(t)
	_, err := Load(dir, n, Options{})
	if err == nil {
		t.Fatal("a truncated label stream loaded")
	}
	if errors.Is(err, ErrCountMismatch) {
		t.Fatalf("got ErrCountMismatch, want a node-label read error: %v", err)
	}
	if !strings.Contains(err.Error(), "node-label") {
		t.Fatalf("error %v does not mention node-label", err)
	}
}

// TestLoadRefusesSurplusLabelLines: a label file longer than the feature
// file is a misaligned pair, not extra rows to drop.
func TestLoadRefusesSurplusLabelLines(t *testing.T) {
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw")
	if err := os.MkdirAll(raw, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"edge", "node-feat", "num-node-list", "num-edge-list"} {
		b, err := os.ReadFile(filepath.Join("testdata", "raw", f+".csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(raw, f+".csv.gz"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeGZ(t, filepath.Join(raw, "node-label.csv.gz"), "0\n1\n2\n\n4\n5\n6\n") // 7 labels, 6 nodes
	n := openNode(t)
	_, err := Load(dir, n, Options{})
	if err == nil {
		t.Fatal("a label file with more lines than node-feat loaded")
	}
	if !strings.Contains(err.Error(), "more lines than node-feat") {
		t.Fatalf("got %v", err)
	}
}

func writeGZ(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := gzip.NewWriter(f)
	if _, err := w.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

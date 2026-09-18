// internal/ogb/fetch_test.go
package ogb

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

// A products.zip stand-in: the five raw files plus a split file that must
// NOT be extracted.
func fakeZip(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(f)
	for _, name := range []string{"edge", "node-feat", "node-label", "num-node-list", "num-edge-list"} {
		fw, err := w.Create("products/raw/" + name + ".csv.gz")
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join("testdata", "raw", name+".csv.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	fw, _ := w.Create("products/split/sales_ranking/train.csv.gz")
	_, _ = fw.Write([]byte("nope"))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(path)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestVerifyAndExtract(t *testing.T) {
	dir := t.TempDir()
	zp := filepath.Join(dir, "products.zip")
	digest := fakeZip(t, zp)
	if err := Verify(zp, digest); err != nil {
		t.Fatal(err)
	}
	if err := Verify(zp, "00"+digest[2:]); err == nil {
		t.Fatal("a wrong digest verified")
	}
	if _, err := os.Stat(zp); err != nil {
		t.Fatal("a failed verify deleted the file")
	}
	if err := Extract(zp, dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"edge", "node-feat", "node-label", "num-node-list", "num-edge-list"} {
		if _, err := os.Stat(filepath.Join(dir, "raw", name+".csv.gz")); err != nil {
			t.Errorf("%s not extracted: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "split")); err == nil {
		t.Error("split/ was extracted")
	}
	// The extracted files load.
	n := openNode(t)
	if rep, err := Load(dir, n, Options{}); err != nil || rep.Vertices != 6 {
		t.Fatalf("load of the extracted files: %+v, %v", rep, err)
	}
}

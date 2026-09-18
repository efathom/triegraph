// internal/ogb/fetch_test.go
package ogb

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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

// TestFetchRefusesAFileOfTheWrongSize: a products.zip already in place is
// reused only at the recorded size; anything else is an error that names
// both sizes and leaves the file alone.
func TestFetchRefusesAFileOfTheWrongSize(t *testing.T) {
	dir := t.TempDir()
	zp := filepath.Join(dir, "products.zip")
	fakeZip(t, zp)
	err := Fetch(context.Background(), dir, nil)
	if err == nil {
		t.Fatal("a zip of the wrong size was accepted")
	}
	st, serr := os.Stat(zp)
	if serr != nil {
		t.Fatalf("the wrong-size file was removed: %v", serr)
	}
	want := fmt.Sprintf("ogb: %s is %d bytes, want %d; remove it to re-download", zp, st.Size(), ProductsSize)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "raw")); err == nil {
		t.Fatal("raw/ was extracted from a wrong-size zip")
	}
}

func TestVerifyErrorSaysToRemove(t *testing.T) {
	dir := t.TempDir()
	zp := filepath.Join(dir, "products.zip")
	digest := fakeZip(t, zp)
	err := Verify(zp, "00"+digest[2:])
	if !errors.Is(err, ErrDigest) || !strings.HasSuffix(err.Error(), "; remove it to re-download") {
		t.Fatalf("got %v", err)
	}
}

// TestDownloadRemovesThePartFileOnError: a body cut short leaves neither
// products.zip nor products.zip.part behind; a whole one lands under
// its final name with no .part beside it.
func TestDownloadRemovesThePartFileOnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/short":
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte("only ten b"))
		case "/whole":
			_, _ = w.Write([]byte("whole body"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	zp := filepath.Join(dir, "products.zip")

	if err := download(context.Background(), srv.URL+"/short", zp, nil); err == nil {
		t.Fatal("a short body downloaded")
	}
	for _, p := range []string{zp, zp + ".part"} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s left behind after a failed download", p)
		}
	}
	if err := download(context.Background(), srv.URL+"/missing", zp, nil); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("a 404 downloaded: %v", err)
	}
	if _, err := os.Stat(zp + ".part"); err == nil {
		t.Error(".part left behind after a 404")
	}

	var calls int
	if err := download(context.Background(), srv.URL+"/whole", zp, func(done, total int64) { calls++ }); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(zp); err != nil || string(b) != "whole body" {
		t.Fatalf("downloaded %q, %v", b, err)
	}
	if _, err := os.Stat(zp + ".part"); err == nil {
		t.Error(".part left behind after a successful download")
	}
	if calls == 0 {
		t.Error("progress was never reported")
	}
}

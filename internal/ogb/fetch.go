// internal/ogb/fetch.go
package ogb

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ProductsURL is where OGB publishes ogbn-products.
const ProductsURL = "http://snap.stanford.edu/ogb/data/nodeproppred/products.zip"

// ProductsSHA256 is the zip's digest, recorded from the first download and
// checked on every later one: ProductsSize bytes, fetched 2026-09-17
// (the archive's members are dated 2020-05-04, RELEASE_v1). Fetch refuses
// to run without it, since an unverified dataset is a number with no
// provenance.
var ProductsSHA256 = "5ea0a112edaec2141c0a2a612dd4aed58df97ff3e1ab1a0ca8238f43cbbb50a8"

// ProductsSize is the zip's length, recorded with the digest. A file already
// in place is only reused at this size; a partial or foreign one is an
// error, never overwritten or deleted.
const ProductsSize int64 = 1_480_993_786

var (
	ErrDigest   = errors.New("ogb: products.zip digest mismatch")
	ErrNoDigest = errors.New("ogb: no recorded digest for products.zip")
)

// httpClient bounds the wait for the response headers only: the body is
// 1.4 GB, so an overall timeout would have to be a guess at the link.
var httpClient = &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 60 * time.Second}}

// rawFiles are the members Extract keeps; the split and mapping files are
// not needed to load the graph.
var rawFiles = []string{"edge", "node-feat", "node-label", "num-node-list", "num-edge-list"}

// Fetch downloads products.zip into out (skipped when a file of the
// recorded size is already there -- its digest then decides whether it is
// whole; a file of another size is an error), verifies it, and extracts
// raw/. progress, if set, is called with bytes done and total (total is
// -1 when the server does not say) during the download.
func Fetch(ctx context.Context, out string, progress func(done, total int64)) error {
	if ProductsSHA256 == "" {
		return ErrNoDigest
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	zp := filepath.Join(out, "products.zip")
	switch st, err := os.Stat(zp); {
	case err == nil && st.Size() != ProductsSize:
		return fmt.Errorf("ogb: %s is %d bytes, want %d; remove it to re-download", zp, st.Size(), ProductsSize)
	case err != nil:
		if err := download(ctx, ProductsURL, zp, progress); err != nil {
			return err
		}
	}
	if err := Verify(zp, ProductsSHA256); err != nil {
		return err
	}
	return Extract(zp, out)
}

// download streams url into a temp file beside path and renames on
// success, so an interrupted download never looks like a finished one;
// on failure the temp file is removed.
func download(ctx context.Context, url, path string, progress func(done, total int64)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("ogb: download: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("ogb: download: %s", resp.Status)
	}
	tmp := path + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := copyBody(f, resp, progress); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// copyBody streams resp's body into f, reporting progress every 5 s and
// once at the end.
func copyBody(f *os.File, resp *http.Response, progress func(done, total int64)) error {
	var done int64
	last := time.Now()
	buf := make([]byte, 1<<20)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				return werr
			}
			done += int64(n)
			if progress != nil && time.Since(last) >= 5*time.Second {
				progress(done, resp.ContentLength)
				last = time.Now()
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("ogb: download: %w", rerr)
		}
	}
	if progress != nil {
		progress(done, resp.ContentLength)
	}
	return nil
}

// Verify checks path's sha256 against wantHex. It deletes nothing.
func Verify(path, wantHex string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, wantHex) {
		return fmt.Errorf("%w: %s has %s, want %s; remove it to re-download", ErrDigest, path, got, wantHex)
	}
	return nil
}

// Extract writes the raw/ members of zipPath into out/raw/, nothing else.
func Extract(zipPath, out string) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return fmt.Errorf("ogb: %s: %w", zipPath, err)
	}
	defer func() { _ = zr.Close() }()
	raw := filepath.Join(out, "raw")
	if err := os.MkdirAll(raw, 0o755); err != nil {
		return err
	}
	want := map[string]bool{}
	for _, name := range rawFiles {
		want["products/raw/"+name+".csv.gz"] = true
	}
	found := 0
	for _, m := range zr.File {
		if !want[m.Name] {
			continue
		}
		if err := extractMember(m, filepath.Join(raw, filepath.Base(m.Name))); err != nil {
			return err
		}
		found++
	}
	if found != len(rawFiles) {
		return fmt.Errorf("ogb: %s holds %d of the %d raw files", zipPath, found, len(rawFiles))
	}
	return nil
}

func extractMember(m *zip.File, dst string) error {
	r, err := m.Open()
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

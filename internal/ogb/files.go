// Package ogb loads Open Graph Benchmark node-property datasets into a
// store and fetches them (design 2026-09-17, M4-6a). Only ogbn-products
// today: one label, one undirected relation written both ways, a 100-dim
// feature row and an integer class per node.
package ogb

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// openGZ opens a gzipped text file for line scanning. A megabyte of read
// buffer, as the LDBC loader found necessary, and room for an 8 MiB line
// (a 100-float row is ~2 KB; the margin is for a future wider dataset).
func openGZ(path string) (*bufio.Scanner, func() error, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	zr, err := gzip.NewReader(bufio.NewReaderSize(f, 1<<20))
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("ogb: %s: %w", path, err)
	}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 8<<20)
	closer := func() error {
		zerr := zr.Close()
		if err := f.Close(); err != nil {
			return err
		}
		return zerr
	}
	return sc, closer, nil
}

// readCount reads the single integer in a num-*-list.csv.gz.
func readCount(path string) (int64, error) {
	sc, closer, err := openGZ(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = closer() }()
	if !sc.Scan() {
		return 0, fmt.Errorf("ogb: %s: empty", path)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(sc.Text()), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("ogb: %s: %w", path, err)
	}
	return n, nil
}

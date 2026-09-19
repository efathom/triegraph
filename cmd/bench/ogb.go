// Command triegraph-bench ogb fetch|load: downloads and loads the
// ogbn-products dataset (spec M4-6a).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"triegraph/internal/ogb"
	"triegraph/internal/server"
)

// ogbCmd dispatches `bench ogb fetch|load`.
func ogbCmd(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	switch args[0] {
	case "fetch":
		return ogbFetch(args[1:])
	case "load":
		return ogbLoad(args[1:])
	}
	usage()
	return 2
}

func ogbFetch(args []string) int {
	fs := flag.NewFlagSet("ogb fetch", flag.ExitOnError)
	out := fs.String("out", "", "directory for products.zip and raw/ (required)")
	_ = fs.Parse(args)
	if *out == "" {
		log.Print("--out is required")
		return 2
	}
	start := time.Now()
	err := ogb.Fetch(context.Background(), *out, func(done, total int64) {
		if total > 0 {
			log.Printf("downloaded %d of %d MiB", done>>20, total>>20)
		} else {
			log.Printf("downloaded %d MiB", done>>20)
		}
	})
	if err != nil {
		log.Printf("ogb fetch: %v", err)
		return 1
	}
	fmt.Printf("ogbn-products raw files in %s in %s\n", filepath.Join(*out, "raw"), time.Since(start).Round(time.Second))
	return 0
}

func ogbLoad(args []string) int {
	fs := flag.NewFlagSet("ogb load", flag.ExitOnError)
	input := fs.String("input", "", "directory holding raw/ from `ogb fetch` (required)")
	data := fs.String("data", "", "storage directory (required)")
	batch := fs.Int("batch", 10_000, "rows per write transaction")
	workers := fs.Int("workers", 0, "edge batches committing concurrently (0: the loader's default)")
	managed := fs.Bool("managed", false, "open the store in Badger's managed mode")
	_ = fs.Parse(args)
	if *input == "" || *data == "" {
		log.Print("--input and --data are required")
		return 2
	}
	n, err := server.Open(server.Options{Dir: *data, PID: 1, Managed: *managed})
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() {
		if err := n.Close(); err != nil {
			log.Printf("close: %v", err)
		}
	}()
	// Progress is called from the edge workers concurrently; last is shared.
	var progMu sync.Mutex
	last := time.Now()
	rep, err := ogb.Load(*input, n, ogb.Options{
		BatchSize: *batch, Workers: *workers,
		Progress: func(r ogb.Report) {
			progMu.Lock()
			defer progMu.Unlock()
			if time.Since(last) < 5*time.Second {
				return
			}
			last = time.Now()
			log.Printf("loaded %d vertices, %d edges", r.Vertices, r.Edges)
		},
	})
	if err != nil {
		log.Printf("ogb load: %v", err)
		return 1
	}
	fmt.Printf("loaded %d vertices, %d undirected edges in %s (vertices %s, edges %s)\n",
		rep.Vertices, rep.Edges, rep.Elapsed.Round(time.Second),
		rep.VertexTime.Round(time.Second), rep.EdgeTime.Round(time.Second))
	fmt.Printf("snapshot: %d out-edges in %s\n", rep.SnapshotEdges, rep.SnapshotTime.Round(time.Second))
	if *managed {
		if err := os.WriteFile(filepath.Join(*data, managedMarker), nil, 0o644); err != nil {
			log.Printf("marking the store managed: %v", err)
			return 1
		}
	}
	return 0
}

package snbgen

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Options configures a generation run.
type Options struct {
	Dir      string      // output directory; must not already exist
	Scale    float64     // 1.0 is the SF1 base table in model.go
	Seed     uint64      // 0 means the default, so a zero Options is usable
	Jobs     int         // concurrent files; 0 means GOMAXPROCS
	Progress func(Stats) // called from the coordinator, never from a worker
	// Features, when positive, also writes <prefix>_features.npy per
	// vertex file: a float32 array of that many dims with one row per
	// vertex, in file order, for the loader's Options.Features. Seeded
	// standard normal, so a dataset's features are reproducible like
	// its rows.
	Features int
}

// DefaultSeed is what an unset Options.Seed means.
const DefaultSeed = 42

// Stats counts what was written. Vertices and Edges are emitted rows, not
// requested rows, so they can be compared against the loader's own totals.
type Stats struct {
	Vertices int64
	Edges    int64
	Bytes    int64
	Elapsed  time.Duration
}

// Generate writes an LDBC-SNB-shaped dataset into opts.Dir.
//
// It writes into a sibling temporary directory and renames on success, so
// an interrupted run cannot leave behind a directory that loads as if it
// were whole -- which would surface as a graph quietly missing a third of
// its edges.
func Generate(opts Options) (Stats, error) {
	if opts.Scale <= 0 {
		return Stats{}, fmt.Errorf("snbgen: scale must be positive, got %g", opts.Scale)
	}
	if opts.Dir == "" {
		return Stats{}, errors.New("snbgen: no output directory")
	}
	if opts.Seed == 0 {
		opts.Seed = DefaultSeed
	}
	if opts.Jobs <= 0 {
		opts.Jobs = runtime.GOMAXPROCS(0)
	}
	if _, err := os.Stat(opts.Dir); err == nil {
		return Stats{}, fmt.Errorf("snbgen: %s already exists", opts.Dir)
	}

	dir := filepath.Clean(opts.Dir)
	tmp := filepath.Join(filepath.Dir(dir), "."+filepath.Base(dir)+".snbgen.part")
	if err := os.RemoveAll(tmp); err != nil {
		return Stats{}, err
	}
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return Stats{}, err
	}

	st, err := generateInto(tmp, opts)
	if err != nil {
		_ = os.RemoveAll(tmp)
		return Stats{}, err
	}
	if err := os.Rename(tmp, dir); err != nil {
		_ = os.RemoveAll(tmp)
		return Stats{}, err
	}
	return st, nil
}

// job is one file. Each gets its own PCG stream keyed by its index, so a
// file's bytes do not depend on how the workers were scheduled and any
// one file is reproducible without generating its neighbours.
type job struct {
	prefix string
	run    func(w *writer, r *rand.Rand) (rows int64, err error)
	edges  bool
	// raw, when set, writes the file itself (a .npy, not a CSV) and run
	// is ignored. name is then the whole file name.
	raw  func(f io.Writer, r *rand.Rand) (rows, bytes int64, err error)
	name string
}

func jobs(opts Options) []job {
	c := counts(opts.Scale)
	out := make([]job, 0, int(numKinds)+len(edgeSpecs))
	for k := Kind(0); k < numKinds; k++ {
		out = append(out, job{
			prefix: vertexPrefixes[k],
			run: func(w *writer, _ *rand.Rand) (int64, error) {
				return writeVertexFile(w, k, c, opts.Seed)
			},
		})
	}
	if opts.Features > 0 {
		for k := Kind(0); k < numKinds; k++ {
			out = append(out, job{
				name: vertexPrefixes[k] + "_features.npy",
				raw: func(f io.Writer, r *rand.Rand) (int64, int64, error) {
					return writeFeatureFile(f, c.Of(k), opts.Features, r)
				},
			})
		}
	}
	for _, s := range edgeSpecs {
		out = append(out, job{
			prefix: s.Prefix,
			run: func(w *writer, r *rand.Rand) (int64, error) {
				return writeEdgeFile(w, s, c, opts.Seed, r)
			},
			edges: true,
		})
	}
	return out
}

func generateInto(dir string, opts Options) (Stats, error) {
	start := time.Now()
	js := jobs(opts)

	var vertices, edges, bytes atomic.Int64
	var firstErr error
	var errOnce sync.Once
	stop := make(chan struct{})

	sem := make(chan struct{}, opts.Jobs)
	var wg sync.WaitGroup
	for i, j := range js {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, j job) {
			defer wg.Done()
			defer func() { <-sem }()
			select {
			case <-stop:
				return // an earlier file failed; do not write more
			default:
			}
			name := j.prefix + ".csv"
			if j.raw != nil {
				name = j.name
			}
			n, b, err := writeFile(filepath.Join(dir, name), j,
				rand.New(rand.NewPCG(opts.Seed, uint64(i))))
			if err != nil {
				errOnce.Do(func() { firstErr = err; close(stop) })
				return
			}
			switch {
			case j.raw != nil:
				// Feature rows are neither vertices nor edges.
			case j.edges:
				edges.Add(n)
			default:
				vertices.Add(n)
			}
			bytes.Add(b)
		}(i, j)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	if opts.Progress != nil {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
	poll:
		for {
			select {
			case <-done:
				break poll
			case <-tick.C:
				opts.Progress(Stats{
					Vertices: vertices.Load(), Edges: edges.Load(),
					Bytes: bytes.Load(), Elapsed: time.Since(start),
				})
			}
		}
	}
	<-done

	if firstErr != nil {
		return Stats{}, firstErr
	}
	return Stats{
		Vertices: vertices.Load(), Edges: edges.Load(),
		Bytes: bytes.Load(), Elapsed: time.Since(start),
	}, nil
}

func writeFile(path string, j job, r *rand.Rand) (rows, bytes int64, err error) {
	f, err := os.Create(path)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}()
	if j.raw != nil {
		return j.raw(f, r)
	}
	w := newWriter(f)
	rows, err = j.run(w, r)
	if err != nil {
		return rows, w.bytes(), err
	}
	if err := w.end(); err != nil {
		return rows, w.bytes(), err
	}
	return rows, w.bytes(), nil
}

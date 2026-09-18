package ogb

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

const (
	LabelProduct    = "Product"
	EdgeCoPurchased = "CO_PURCHASED"
	PropEmb         = "emb"
	PropLabel       = "label"
	// Dims is ogbn-products' feature width. A row of any other width is
	// an error: a silently padded or truncated feature table trains fine
	// and answers wrong.
	Dims = 100
)

// ErrCountMismatch means a phase read a different number of rows than the
// dataset's num-*-list says it holds.
var ErrCountMismatch = errors.New("ogb: row count does not match num-*-list")

// Options configures a load.
type Options struct {
	BatchSize int          // rows per write transaction; 0 = 10,000
	Workers   int          // edge batches committing concurrently; 0 = 4
	Progress  func(Report) // called every batch from the loader's goroutines
}

// Report summarises a load.
type Report struct {
	Vertices, Edges                             int64
	Elapsed, VertexTime, EdgeTime, SnapshotTime time.Duration
	SnapshotEdges                               int
}

// The LDBC loader's per-transaction budget, for the same reason: Badger
// refuses a transaction above 15% of its memtable, and a 100-float row is
// ~430 bytes of value.
const (
	batchBudgetBytes   = 4 << 20
	batchBudgetEntries = 40_000
	entryOverhead      = 64
	defaultBatch       = 10_000
	defaultWorkers     = 4
)

// Load streams the raw/ files of an ogbn-products download into n.
func Load(dir string, n *server.Node, opts Options) (Report, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatch
	}
	if opts.Workers <= 0 {
		opts.Workers = defaultWorkers
	}
	raw := filepath.Join(dir, "raw")
	cat := n.Catalog()
	lid, err := cat.EnsureLabel(LabelProduct)
	if err != nil {
		return Report{}, err
	}
	eid, err := cat.EnsureEdgeType(EdgeCoPurchased)
	if err != nil {
		return Report{}, err
	}
	embID, err := cat.EnsureProp(PropEmb)
	if err != nil {
		return Report{}, err
	}
	lblID, err := cat.EnsureProp(PropLabel)
	if err != nil {
		return Report{}, err
	}
	wantNodes, err := readCount(filepath.Join(raw, "num-node-list.csv.gz"))
	if err != nil {
		return Report{}, err
	}
	wantEdges, err := readCount(filepath.Join(raw, "num-edge-list.csv.gz"))
	if err != nil {
		return Report{}, err
	}

	var rep Report
	start := time.Now()
	if err := loadVertices(raw, n, lid, embID, lblID, opts, &rep); err != nil {
		return rep, err
	}
	if rep.Vertices != wantNodes {
		return rep, fmt.Errorf("%w: read %d nodes, num-node-list says %d", ErrCountMismatch, rep.Vertices, wantNodes)
	}
	rep.VertexTime = time.Since(start)
	edgeStart := time.Now()
	if err := loadEdges(raw, n, eid, opts, &rep); err != nil {
		return rep, err
	}
	if rep.Edges != wantEdges {
		return rep, fmt.Errorf("%w: read %d edges, num-edge-list says %d", ErrCountMismatch, rep.Edges, wantEdges)
	}
	rep.EdgeTime = time.Since(edgeStart)
	snapStart := time.Now()
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		return rep, fmt.Errorf("ogb: snapshot: %w", err)
	}
	rep.SnapshotTime = time.Since(snapStart)
	rep.SnapshotEdges = n.SnapshotEdges()
	rep.Elapsed = time.Since(start)
	return rep, nil
}

// loadVertices is serial: the vertex rows carry the values and Badger's
// single writer bounds the phase however it is fed (see ldbc.streamVertices).
func loadVertices(raw string, n *server.Node, lid, embID, lblID uint16, opts Options, rep *Report) error {
	feats, closeF, err := openGZ(filepath.Join(raw, "node-feat.csv.gz"))
	if err != nil {
		return err
	}
	defer func() { _ = closeF() }()
	labels, closeL, err := openGZ(filepath.Join(raw, "node-label.csv.gz"))
	if err != nil {
		return err
	}
	defer func() { _ = closeL() }()

	pid := n.PID()
	line := int64(0)
	row := make([]float32, Dims)
	done := false
	for !done {
		err := n.Write(func(x *kv.Txn) error {
			var spent budget
			for i := 0; i < opts.BatchSize && !spent.full(); i++ {
				if !feats.Scan() {
					done = true
					return feats.Err()
				}
				line++
				vid := uint64(line) // vid = ogb id + 1; ids are the 0-based line numbers
				if err := parseRow(feats.Text(), row); err != nil {
					return fmt.Errorf("ogb: node-feat.csv.gz line %d: %w", line, err)
				}
				label := int64(-1)
				if labels.Scan() {
					if s := strings.TrimSpace(labels.Text()); s != "" {
						v, err := strconv.ParseInt(s, 10, 64)
						if err != nil {
							return fmt.Errorf("ogb: node-label.csv.gz line %d: %w", line, err)
						}
						label = v
					}
				} else if err := labels.Err(); err != nil {
					// A false Scan is either true EOF (no label for this
					// or any later node: err is nil, -1 stands) or a real
					// read/gzip failure. Treating the latter as EOF would
					// silently write -1 for this node and every node
					// after it, and the phase would keep committing wrong
					// data until this file's own error surfaced at the
					// very end.
					return fmt.Errorf("ogb: node-label.csv.gz line %d: %w", line, err)
				}
				if err := x.CreateVertex(pid, vid, []uint16{lid}); err != nil {
					return err
				}
				emb := exec.EncodeValue(exec.Vector32(row))
				if err := x.Set(kv.VertexPropKey(pid, vid, embID), emb); err != nil {
					return err
				}
				lbl := exec.EncodeValue(exec.Int(label))
				if err := x.Set(kv.VertexPropKey(pid, vid, lblID), lbl); err != nil {
					return err
				}
				spent.spend(4, len(emb)+len(lbl))
				rep.Vertices++
			}
			return nil
		})
		if err != nil {
			return err
		}
		if opts.Progress != nil {
			opts.Progress(*rep)
		}
	}
	// The feature file is the row count; a label file with more lines is
	// not the same dataset, and silently dropping the surplus would hide
	// that the two are misaligned.
	if labels.Scan() {
		return fmt.Errorf("ogb: node-label.csv.gz has more lines than node-feat.csv.gz (%d)", line)
	}
	return labels.Err()
}

// parseRow fills row from a comma-separated line of exactly Dims floats.
func parseRow(s string, row []float32) error {
	i := 0
	for len(s) > 0 {
		j := strings.IndexByte(s, ',')
		field := s
		if j >= 0 {
			field, s = s[:j], s[j+1:]
		} else {
			s = ""
		}
		if i >= Dims {
			return fmt.Errorf("more than %d values", Dims)
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(field), 32)
		if err != nil {
			return fmt.Errorf("value %d: %w", i, err)
		}
		row[i] = float32(f)
		i++
	}
	if i != Dims {
		return fmt.Errorf("%d values, want %d", i, Dims)
	}
	return nil
}

type budget struct{ bytes, entries int64 }

func (b *budget) spend(entries, valueBytes int) {
	b.entries += int64(entries)
	b.bytes += int64(valueBytes) + int64(entries)*entryOverhead
}
func (b *budget) full() bool { return b.bytes >= batchBudgetBytes || b.entries >= batchBudgetEntries }

type edgeRow struct{ a, b uint64 } // vids, both directions written

// loadEdges parses on this goroutine and commits on Workers, with the
// per-type counter deferred and applied once at the end: inline, every
// batch bumps the same key and every commit conflicts (ldbc.streamEdges).
func loadEdges(raw string, n *server.Node, eid uint16, opts Options, rep *Report) error {
	sc, closer, err := openGZ(filepath.Join(raw, "edge.csv.gz"))
	if err != nil {
		return err
	}
	defer func() { _ = closer() }()
	pid := n.PID()

	// An undirected edge is up to four rows (out and in, both ways):
	// budget the batch for that.
	perBatch := opts.BatchSize
	if perBatch*4*entryOverhead > batchBudgetBytes {
		perBatch = batchBudgetBytes / (4 * entryOverhead)
	}
	if perBatch*4 > batchBudgetEntries {
		perBatch = batchBudgetEntries / 4
	}

	batches := make(chan []edgeRow, opts.Workers*2)
	errs := make(chan error, opts.Workers)
	var edges atomic.Int64
	var countMu sync.Mutex
	counts := map[string]uint64{}
	var wg sync.WaitGroup
	for w := 0; w < opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range batches {
				bumps, err := commitEdges(n, pid, eid, b)
				if err != nil {
					errs <- err
					return
				}
				countMu.Lock()
				for k, c := range bumps {
					counts[k] += c
				}
				countMu.Unlock()
				edges.Add(int64(len(b)))
				if opts.Progress != nil {
					opts.Progress(Report{Vertices: rep.Vertices, Edges: edges.Load()})
				}
			}
		}()
	}

	var parseErr error
	line := int64(0)
	cur := make([]edgeRow, 0, perBatch)
parse:
	for sc.Scan() {
		select {
		case err := <-errs:
			parseErr = err
			break parse
		default:
		}
		line++
		s := sc.Text()
		j := strings.IndexByte(s, ',')
		if j < 0 {
			parseErr = fmt.Errorf("ogb: edge.csv.gz line %d: no comma", line)
			break
		}
		a, err := strconv.ParseUint(strings.TrimSpace(s[:j]), 10, 64)
		if err != nil {
			parseErr = fmt.Errorf("ogb: edge.csv.gz line %d: %w", line, err)
			break
		}
		b, err := strconv.ParseUint(strings.TrimSpace(s[j+1:]), 10, 64)
		if err != nil {
			parseErr = fmt.Errorf("ogb: edge.csv.gz line %d: %w", line, err)
			break
		}
		cur = append(cur, edgeRow{a + 1, b + 1})
		if len(cur) == perBatch {
			select {
			case batches <- cur:
			case err := <-errs:
				parseErr = err
			}
			if parseErr != nil {
				break
			}
			cur = make([]edgeRow, 0, perBatch)
		}
	}
	if parseErr == nil {
		parseErr = sc.Err()
	}
	if parseErr == nil && len(cur) > 0 {
		select {
		case batches <- cur:
		case err := <-errs:
			parseErr = err
		}
	}
	close(batches)
	wg.Wait()
	close(errs)
	if parseErr != nil {
		return parseErr
	}
	for err := range errs {
		if err != nil {
			return err
		}
	}
	if err := n.Write(func(x *kv.Txn) error {
		for k, c := range counts {
			if err := x.AddCounter([]byte(k), c); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("ogb: apply edge counters: %w", err)
	}
	rep.Edges += edges.Load()
	if opts.Progress != nil {
		opts.Progress(*rep)
	}
	return nil
}

// commitEdges writes one batch both ways (a self-loop once), retrying a
// write conflict the way the LDBC loader does.
func commitEdges(n *server.Node, pid uint32, eid uint16, rows []edgeRow) (map[string]uint64, error) {
	for attempt := 0; ; attempt++ {
		var bumps map[string]uint64
		err := n.Write(func(x *kv.Txn) error {
			x.DeferCounters()
			bumps = x.DeferredCounters()
			for _, r := range rows {
				if err := x.SetEdgeLocal(pid, r.a, eid, r.b, 0, nil); err != nil {
					return err
				}
				if r.a != r.b {
					if err := x.SetEdgeLocal(pid, r.b, eid, r.a, 0, nil); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err == nil {
			return bumps, nil
		}
		if !errors.Is(err, kv.ErrConflict) || attempt >= 8 {
			return nil, err
		}
	}
}

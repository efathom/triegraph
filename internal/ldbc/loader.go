package ldbc

import (
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/features"
	"triegraph/internal/kv"
	"triegraph/internal/server"
)

// Options configures a load.
type Options struct {
	BatchSize int
	Progress  func(Report)
	// Workers is how many edge batches commit concurrently. 0 means
	// defaultWorkers. Vertices are always serial: they share a vid
	// counter, and it would not help -- see streamVertices.
	Workers int
	// Features maps a vertex label to a .npy file whose row i is the
	// feature vector of that label's CSV row i (design 2026-09-12, §5).
	// The array must be 2-D float32 or float16 with exactly one row per
	// CSV row; anything else fails the load rather than misaligning
	// features against vertices. Each row is stored as the KindVector
	// property FeatureProp on its vertex.
	Features map[string]string
}

// FeatureProp is the property a loaded feature row is stored under, and
// so the name of the feature group the sampling service serves it as.
const FeatureProp = "emb"

// defaultWorkers is the edge-phase concurrency. Badger merges concurrent
// commits into one write, so the gain is in overlapping parsing with
// committing rather than in parallel I/O; past a handful of workers there
// is nothing left to overlap.
const defaultWorkers = 4

// Report summarises a load.
type Report struct {
	Vertices int64
	Edges    int64
	Elapsed  time.Duration
	// VertexTime and EdgeTime split Elapsed by phase. The two phases are
	// loaded differently -- see streamEdges -- and a total hides which
	// one a change moved.
	VertexTime time.Duration
	EdgeTime   time.Duration
}

// Load streams the LDBC CSV dataset in dir into n.
func Load(dir string, n *server.Node, opts Options) (Report, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = 1000
	}
	// Every individual file is optional, because a dataset may omit one.
	// The directory is not: with no directory at all there is nothing to
	// open, and reporting a successful zero-row load let a benchmark run
	// against an empty store and print numbers for it.
	if st, err := os.Stat(dir); err != nil {
		return Report{}, fmt.Errorf("ldbc: input directory: %w", err)
	} else if !st.IsDir() {
		return Report{}, fmt.Errorf("ldbc: input %q is not a directory", dir)
	}
	start := time.Now()
	l := New(n)
	if err := l.registerSchema(); err != nil {
		return Report{}, err
	}
	rep := Report{}
	if err := l.loadVertices(dir, opts, &rep); err != nil {
		return rep, err
	}
	rep.VertexTime = time.Since(start)
	if err := l.loadEdges(dir, opts, &rep); err != nil {
		return rep, err
	}
	rep.Elapsed = time.Since(start)
	rep.EdgeTime = rep.Elapsed - rep.VertexTime
	return rep, nil
}

// Loader resolves external ids and streams rows into a node.
type Loader struct {
	n   *server.Node
	cat *catalog.KV
	pid uint32
}

// New returns a loader bound to n.
func New(n *server.Node) *Loader {
	return &Loader{n: n, cat: n.Catalog(), pid: n.PID()}
}

// registerSchema ensures every label, edge type and property name has a
// stable id before any data is read, so ids are dense and deterministic.
func (l *Loader) registerSchema() error {
	// Registered first so it takes a low, stable property id: every vertex
	// of every label carries it.
	if _, err := l.cat.EnsureProp(extIDProp); err != nil {
		return err
	}
	for _, vf := range vertexFiles {
		if _, err := l.cat.EnsureLabel(vf.Label); err != nil {
			return err
		}
		for _, p := range vf.Props {
			if _, err := l.cat.EnsureProp(p.Name); err != nil {
				return err
			}
		}
	}
	for _, name := range derivedLabels {
		if _, err := l.cat.EnsureLabel(name); err != nil {
			return err
		}
	}
	for _, ef := range edgeFiles {
		if _, err := l.cat.EnsureEdgeType(ef.EType); err != nil {
			return err
		}
	}
	return nil
}

// errEOF signals that a batch reached end-of-file: commit and stop.
var errEOF = errors.New("ldbc: eof")

// A row count alone cannot bound a write transaction. Badger refuses one
// larger than 15% of MemTableSize -- 9.6 MiB at internal/kv's 64 MiB --
// and charges every entry its key, its value and a skiplist node against
// that ceiling. 10,000 Tags fit comfortably; 10,000 Posts with real
// bodies do not, and the load dies partway through with "Txn is too big
// to fit into one request". So a batch also stops when it has spent its
// budget, whatever Options.BatchSize said.
//
// The figures are deliberately half of Badger's, because what is counted
// here is an estimate: it charges a flat per-entry overhead rather than
// walking Badger's own accounting.
const (
	batchBudgetBytes   = 4 << 20
	batchBudgetEntries = 40_000

	// entryOverhead approximates the key plus the skiplist node Badger
	// charges for an entry whose value this loader knows the size of.
	entryOverhead = 64
)

// budget tracks what one write transaction has spent.
type budget struct {
	bytes   int64
	entries int64
}

func (b *budget) spend(entries int, valueBytes int) {
	b.entries += int64(entries)
	b.bytes += int64(valueBytes) + int64(entries)*entryOverhead
}

func (b *budget) full() bool {
	return b.bytes >= batchBudgetBytes || b.entries >= batchBudgetEntries
}

// openCSV opens an LDBC pipe-separated file and reads its header, returning
// both the header slice and a name->index map.
//
// The slice matters: a self-join file repeats a column name
// ("Place.id|Place.id"), and the map keeps only the last index for it.
func openCSV(path string) (*os.File, *csv.Reader, []string, map[string]int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	// A megabyte of buffer, not bufio's 4 KiB default: at SF1 the CSVs
	// run to a gigabyte, and read(2) per 4 KiB was 12 s of CPU.
	r := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
	r.Comma = '|'
	r.FieldsPerRecord = -1
	r.ReuseRecord = true // the loader copies what it keeps
	raw, err := r.Read()
	if err != nil {
		_ = f.Close()
		return nil, nil, nil, nil, err
	}
	header := make([]string, len(raw))
	col := map[string]int{}
	for i, h := range raw {
		header[i] = strings.TrimSpace(h)
		col[header[i]] = i
	}
	return f, r, header, col, nil
}

func (l *Loader) loadVertices(dir string, opts Options, rep *Report) error {
	for _, vf := range vertexFiles {
		path := filepath.Join(dir, vf.Prefix+".csv")
		if _, err := os.Stat(path); os.IsNotExist(err) {
			continue // a dataset may omit a file
		}
		if err := l.streamVertices(path, vf, opts, rep); err != nil {
			return err
		}
	}
	return nil
}

// column binds a propSpec to its index, dropping specs the file does not have.
type boundProp struct {
	spec propSpec
	col  int
	id   uint16
}

// streamVertices is SERIAL, and measured to be so for a reason.
//
// Pipelined the way streamEdges is -- vids reserved ahead in file order,
// batches committed by workers with the counter kept out of every
// transaction -- the phase took 37 s at SF1 against 33 s serial. Two
// things were learned. First, a read-write transaction with tens of
// thousands of reads is expensive to COMMIT under concurrency: Badger
// checks every recorded read against every transaction committed since
// it began, under one lock, and that check alone was 39 s. Second, with
// the reads removed the phase was still no faster, because it is bound
// by Badger's single writer goroutine: the vertex rows carry the values
// (a Post body is a kilobyte), and writing them to the memtable and its
// mmap'd WAL is ~40 s of that goroutine's time whatever feeds it. Edges
// carry no values, which is why overlapping their parse with their
// commit paid and this would not.
func (l *Loader) streamVertices(path string, vf vertexFile, opts Options, rep *Report) error {
	f, r, _, col, err := openCSV(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	idCol, ok := col["id"]
	if !ok {
		return fmt.Errorf("ldbc: %s: no id column", path)
	}
	props := make([]boundProp, 0, len(vf.Props)+1)

	// The `id` column is stored as a property as well as being resolved to
	// a vid. LDBC's `id` is a property of the entity, not an
	// engine-internal vertex id, and every Interactive complex read seeds
	// on it (`person.id = $personId`). Dropping it after resolution left
	// those queries with no way to name a starting vertex, which is what
	// made the IC-shaped benchmarks unseeded scans over a whole label.
	//
	// It is added here rather than in each vertexFile's Props because
	// every entity file has an id column by definition, and a schema
	// entry that omitted it would silently lose the seed for that label.
	// propInt, not text: against a string, `WHERE p.id = 933` compares an
	// int to a string and matches nothing.
	idProp, err := l.cat.EnsureProp(extIDProp)
	if err != nil {
		return err
	}
	props = append(props, boundProp{
		spec: propSpec{Name: extIDProp, Kind: propInt}, col: idCol, id: idProp,
	})

	for _, spec := range vf.Props {
		i, ok := col[spec.Name]
		if !ok {
			continue
		}
		id, err := l.cat.EnsureProp(spec.Name)
		if err != nil {
			return err
		}
		props = append(props, boundProp{spec: spec, col: i, id: id})
	}
	lid, err := l.cat.EnsureLabel(vf.Label)
	if err != nil {
		return err
	}
	var feats *featureTable
	if fpath, ok := opts.Features[vf.Label]; ok {
		feats, err = openFeatures(fpath)
		if err != nil {
			return fmt.Errorf("ldbc: features for %s: %w", vf.Label, err)
		}
		feats.prop, err = l.cat.EnsureProp(FeatureProp)
		if err != nil {
			return err
		}
	}
	typeCol := -1
	if vf.TypeColumn != "" {
		if i, ok := col[vf.TypeColumn]; ok {
			typeCol = i
		}
	}

	base := filepath.Base(path)
	line := 1 // the header
	for {
		done, err := l.batch(func(x *kv.Txn) error {
			var spent budget
			for i := 0; i < opts.BatchSize; i++ {
				rec, err := r.Read()
				if err == io.EOF {
					return errEOF
				}
				line++
				if err != nil {
					return fmt.Errorf("ldbc: %s line %d: %w", base, line, err)
				}
				extID, err := strconv.ParseUint(rec[idCol], 10, 64)
				if err != nil {
					return fmt.Errorf("ldbc: %s line %d: bad id %q: %w", base, line, rec[idCol], err)
				}
				labels := []uint16{lid}
				if typeCol >= 0 && typeCol < len(rec) {
					if extra, err := l.derivedLabel(rec[typeCol]); err != nil {
						return err
					} else if extra != 0 {
						labels = append(labels, extra)
					}
				}
				vid, _, err := x.ResolveExtID(l.pid, lid, extID)
				if err != nil {
					return err
				}
				if err := x.CreateVertex(l.pid, vid, labels); err != nil {
					return err
				}
				spent.spend(1+len(labels), 0)
				for _, p := range props {
					if p.col >= len(rec) {
						continue
					}
					val, err := decodeProp(p.spec, rec[p.col])
					if err != nil {
						return fmt.Errorf("ldbc: %s line %d: %s: %w", base, line, p.spec.Name, err)
					}
					if val.IsNull() {
						continue
					}
					enc := exec.EncodeValue(val)
					if err := x.Set(kv.VertexPropKey(l.pid, vid, p.id), enc); err != nil {
						return err
					}
					spent.spend(1, len(enc))
				}
				if feats != nil {
					enc, err := feats.next(base, line)
					if err != nil {
						return err
					}
					if err := x.Set(kv.VertexPropKey(l.pid, vid, feats.prop), enc); err != nil {
						return err
					}
					spent.spend(1, len(enc))
				}
				rep.Vertices++
				if spent.full() {
					return nil // commit here; the outer loop opens another
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if opts.Progress != nil {
			opts.Progress(*rep)
		}
		if done {
			if feats != nil && feats.used != feats.rows {
				return fmt.Errorf("ldbc: %s has %d rows but its feature file has %d", base, feats.used, feats.rows)
			}
			return nil
		}
	}
}

// featureTable is one label's .npy, handed out row by row in CSV order.
type featureTable struct {
	dtype exec.VecDType
	rows  int
	dims  int
	data  []byte
	width int
	used  int
	prop  uint16
}

func openFeatures(path string) (*featureTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	dt, rows, dims, data, err := features.ReadNPY(f)
	if err != nil {
		return nil, err
	}
	return &featureTable{dtype: dt, rows: rows, dims: dims, data: data, width: dims * dt.Width()}, nil
}

// next is the encoded vector for the next CSV row; one row past the end
// is the misalignment the load must fail on.
func (t *featureTable) next(base string, line int) ([]byte, error) {
	if t.used >= t.rows {
		return nil, fmt.Errorf("ldbc: %s line %d: more rows than the feature file's %d", base, line, t.rows)
	}
	row := t.data[t.used*t.width : (t.used+1)*t.width]
	t.used++
	return exec.EncodeValue(exec.VectorRaw(t.dtype, t.dims, row)), nil
}

// derivedLabel maps a `type` column value onto its own label ("city" ->
// City), or 0 when the value is not one the schema knows.
func (l *Loader) derivedLabel(raw string) (uint16, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, nil
	}
	name := strings.ToUpper(v[:1]) + strings.ToLower(v[1:])
	for _, known := range derivedLabels {
		if known == name {
			return l.cat.EnsureLabel(name)
		}
	}
	return 0, nil
}

// decodeProp turns one CSV cell into a typed value. LDBC ships everything
// as text, and storing it that way makes `WHERE m.length > 100` a string
// comparison — "9" would beat "100".
func decodeProp(spec propSpec, raw string) (exec.Value, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return exec.Null(), nil
	}
	switch spec.Kind {
	case propInt:
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return exec.Null(), fmt.Errorf("expected an integer, got %q", s)
		}
		return exec.Int(n), nil
	case propDate:
		t, err := time.Parse(exec.DateLayout, s)
		if err != nil {
			return exec.Null(), fmt.Errorf("expected a date, got %q", s)
		}
		return exec.Str(t.Format(exec.DateLayout)), nil
	case propDateTime:
		// Normalize to the layout Bolt temporal parameters decode to, so a
		// driver-supplied date compares correctly against a loaded one.
		t, err := parseLDBCTime(s)
		if err != nil {
			return exec.Null(), err
		}
		return exec.Str(t.UTC().Format(exec.DateTimeLayout)), nil
	default:
		return exec.Str(s), nil
	}
}

// ldbcTimeLayouts are the forms the generator emits across versions.
var ldbcTimeLayouts = []string{
	"2006-01-02T15:04:05.000-0700",
	"2006-01-02T15:04:05.000Z0700",
	"2006-01-02T15:04:05.000Z07:00",
	"2006-01-02T15:04:05Z0700",
	"2006-01-02T15:04:05",
}

func parseLDBCTime(s string) (time.Time, error) {
	for _, layout := range ldbcTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("expected a date-time, got %q", s)
}

func (l *Loader) loadEdges(dir string, opts Options, rep *Report) error {
	for _, ef := range edgeFiles {
		path := filepath.Join(dir, ef.Prefix+".csv")
		if _, err := os.Stat(path); os.IsNotExist(err) {
			continue
		}
		if err := l.streamEdges(path, ef, opts, rep); err != nil {
			return err
		}
	}
	return nil
}

// edgeRow is one parsed relationship, decoupled from the transaction that
// will write it so that parsing and committing can overlap.
type edgeRow struct {
	from, to uint64
}

func (l *Loader) streamEdges(path string, ef edgeFile, opts Options, rep *Report) error {
	f, r, header, _, err := openCSV(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	fromCol, toCol, err := endpointColumns(header, ef, path)
	if err != nil {
		return err
	}
	eid, err := l.cat.EnsureEdgeType(ef.EType)
	if err != nil {
		return err
	}
	fromLid, err := l.cat.EnsureLabel(ef.FromLbl)
	if err != nil {
		return err
	}
	toLid, err := l.cat.EnsureLabel(ef.ToLbl)
	if err != nil {
		return err
	}

	// PIPELINED. Profiled, a serial load spent 26 s of a 148 s wall clock
	// doing its own work and the rest blocked in db.Update waiting for
	// Badger's single writer goroutine -- then being woken by it, then
	// blocking again. Nothing parsed batch k+1 while batch k committed.
	//
	// So parsing runs on this goroutine and hands full batches to workers
	// that commit them. Edges have no shared counter -- every row is a
	// Set on its own adjacency keys -- so several batches can commit at
	// once and Badger merges concurrent commits into one write, which is
	// what its write path is built for. The one way two edge batches can
	// conflict is both minting a stub for the same never-seen endpoint;
	// that surfaces as Badger's ErrConflict and the batch simply retries.
	//
	// Vertices stay serial; see streamVertices for why pipelining them
	// the same way was tried and gained nothing.
	workers := opts.Workers
	if workers <= 0 {
		workers = defaultWorkers
	}
	batches := make(chan []edgeRow, workers*2)
	errs := make(chan error, workers)
	var edges atomic.Int64
	// Per-edge-type counts, tallied across workers and applied ONCE at the
	// end. Applied inline they are a read-modify-write on one key per
	// edge, on which every concurrent batch conflicts with every other.
	var countMu sync.Mutex
	counts := map[string]uint64{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range batches {
				bumps, err := l.commitEdges(b, eid, fromLid, toLid)
				if err != nil {
					errs <- err
					return
				}
				countMu.Lock()
				for k, n := range bumps {
					counts[k] += n
				}
				countMu.Unlock()
				edges.Add(int64(len(b)))
				if opts.Progress != nil {
					opts.Progress(Report{Vertices: rep.Vertices, Edges: rep.Edges + edges.Load()})
				}
			}
		}()
	}

	base := filepath.Base(path)
	line := 1
	// budget is per batch, not per file: the per-commit ceiling is what
	// Badger enforces, and a stream of edges with no values is a
	// predictable two entries per row.
	perBatch := opts.BatchSize
	if perBatch*2*entryOverhead > batchBudgetBytes {
		perBatch = batchBudgetBytes / (2 * entryOverhead)
	}
	if perBatch*2 > batchBudgetEntries {
		perBatch = batchBudgetEntries / 2
	}

	var parseErr error
	cur := make([]edgeRow, 0, perBatch)
parse:
	for {
		select {
		case err := <-errs:
			parseErr = err
			break parse
		default:
		}
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		line++
		if err != nil {
			parseErr = fmt.Errorf("ldbc: %s line %d: %w", base, line, err)
			break
		}
		fromExt, err := strconv.ParseUint(rec[fromCol], 10, 64)
		if err != nil {
			parseErr = fmt.Errorf("ldbc: %s line %d: bad %s id %q: %w",
				base, line, ef.FromLbl, rec[fromCol], err)
			break
		}
		toExt, err := strconv.ParseUint(rec[toCol], 10, 64)
		if err != nil {
			parseErr = fmt.Errorf("ldbc: %s line %d: bad %s id %q: %w",
				base, line, ef.ToLbl, rec[toCol], err)
			break
		}
		cur = append(cur, edgeRow{from: fromExt, to: toExt})
		if len(cur) == perBatch {
			// The send can block on a full buffer; if every worker has
			// already failed nothing will ever drain it, so the send
			// listens for the failure too. Polling errs once per row
			// above does not cover a parser parked here.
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
	// The deferred counters, once, serially.
	if err := l.n.Write(func(x *kv.Txn) error {
		for k, n := range counts {
			if err := x.AddCounter([]byte(k), n); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("ldbc: %s: apply edge counters: %w", base, err)
	}
	rep.Edges += edges.Load()
	if opts.Progress != nil {
		opts.Progress(*rep)
	}
	return nil
}

// commitEdges writes one parsed batch and returns the counter bumps it
// deferred, retrying a write conflict.
//
// With counters deferred the conflict is real but rare: two batches
// minting a stub for the same never-seen endpoint both bump the vid
// counter, and Badger rejects the second. Retrying re-resolves, finds the
// stub the first one made, and commits with no counter touch.
func (l *Loader) commitEdges(rows []edgeRow, eid, fromLid, toLid uint16) (map[string]uint64, error) {
	for attempt := 0; ; attempt++ {
		var bumps map[string]uint64
		err := l.n.Write(func(x *kv.Txn) error {
			x.DeferCounters()
			bumps = x.DeferredCounters()
			for _, row := range rows {
				from, err := l.resolveEndpoint(x, fromLid, row.from)
				if err != nil {
					return err
				}
				to, err := l.resolveEndpoint(x, toLid, row.to)
				if err != nil {
					return err
				}
				if err := x.SetEdgeOut(l.pid, from, eid, to, 0, nil); err != nil {
					return err
				}
				if err := x.SetEdgeIn(l.pid, to, eid, from, 0); err != nil {
					return err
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

// resolveEndpoint maps an external id to a vid, creating the vertex stub
// and label-index entry when the id was not in a vertex file. Without the
// CreateVertex an endpoint that only appears in an edge file gets a vid
// with no stub and no label entry — invisible to every MATCH, so the edge
// silently goes nowhere.
func (l *Loader) resolveEndpoint(x *kv.Txn, label uint16, extID uint64) (uint64, error) {
	vid, created, err := x.ResolveExtID(l.pid, label, extID)
	if err != nil {
		return 0, err
	}
	if created {
		if err := x.CreateVertex(l.pid, vid, []uint16{label}); err != nil {
			return 0, err
		}
	}
	return vid, nil
}

// endpointColumns finds the two id columns by scanning the header, so a
// self-join file that repeats a column name ("Place.id|Place.id") resolves
// to two different indices rather than to the same one twice.
//
// LDBC names the columns "<Label>.id" in newer generators and "<Label>_id"
// in older ones.
func endpointColumns(header []string, ef edgeFile, path string) (int, int, error) {
	matches := func(name, label string) bool {
		return name == label+".id" || name == label+"_id"
	}
	find := func(label string, skip int) (int, bool) {
		for i, name := range header {
			if i != skip && matches(name, label) {
				return i, true
			}
		}
		return 0, false
	}
	from, ok := find(ef.FromLbl, -1)
	if !ok {
		return 0, 0, fmt.Errorf("ldbc: %s: no id column for %s", path, ef.FromLbl)
	}
	to, ok := find(ef.ToLbl, from)
	if !ok {
		return 0, 0, fmt.Errorf("ldbc: %s: no id column for %s", path, ef.ToLbl)
	}
	return from, to, nil
}

// batch runs fn in one committed transaction, recording which vertices it
// touched so the Tier-1 snapshot stays honest about what it can answer. It
// returns done=true when fn signalled end-of-file (the transaction still
// commits).
func (l *Loader) batch(fn func(*kv.Txn) error) (done bool, err error) {
	err = l.n.Write(func(x *kv.Txn) error {
		if e := fn(x); e != nil {
			if errors.Is(e, errEOF) {
				done = true
				return nil
			}
			return e
		}
		return nil
	})
	return done, err
}

// Resolve maps an external id to an internal vid, allocating the vertex on
// first sight. It is the single-row form of what the streaming loader does
// per batch, and exists for callers that resolve ids outside a load.
func (l *Loader) Resolve(label string, extID uint64) (uint64, error) {
	lid, err := l.cat.EnsureLabel(label)
	if err != nil {
		return 0, err
	}
	var vid uint64
	if err := l.n.Write(func(x *kv.Txn) error {
		var e error
		vid, e = l.resolveEndpoint(x, lid, extID)
		return e
	}); err != nil {
		return 0, err
	}
	return vid, nil
}

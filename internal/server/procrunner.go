package server

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"triegraph/internal/analytics"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
	"triegraph/internal/procs"
)

// NewProcedureRunner binds Cypher procedure names to PIE runs.
//
// dist is nil on a single-node server, and then a run executes in-process
// over this node's one partition. That is not a second implementation of
// anything: pie.FragmentLoop is the only superstep body in the tree, the
// algorithms are the same registry entries, and the run driver's own gate
// proved a single-process run and a distributed one agree exactly. What
// differs is only where the fragments live.
func NewProcedureRunner(n *Node, dist *Distributed) exec.ProcedureRunner {
	return &procRunner{node: n, dist: dist}
}

type procRunner struct {
	node *Node
	dist *Distributed
}

func (p *procRunner) RunProcedure(ctx context.Context, req exec.ProcedureRequest) (exec.ProcedureRows, error) {
	sig, ok := procs.Lookup(req.Name)
	if !ok {
		// Checked here as well as in the planner, because this is reachable
		// from a plan cached before a rolling upgrade removed the procedure.
		return nil, fmt.Errorf("server: no procedure %q", req.Name)
	}
	params, maxSupersteps, err := encodeParams(sig, req.Args)
	if err != nil {
		return nil, err
	}

	pieReq := PIERequest{
		Algorithm: sig.Algorithm, Version: sig.Version,
		Params: params, MaxSupersteps: maxSupersteps,
	}
	if req.TopK != nil && req.TopK.K > 0 {
		// Ask each fragment for its own best K, so the coordinator never
		// holds one row per vertex for a query that wants twenty.
		pieReq.TopK = &CollectTopK{K: req.TopK.K, Desc: req.TopK.Desc}
	}

	var values map[uint64][]byte
	if p.dist != nil {
		res, err := p.dist.RunPIE(ctx, pieReq)
		if err != nil {
			return nil, err
		}
		values = res.Values
	} else {
		values, err = p.runLocal(ctx, pieReq)
		if err != nil {
			return nil, err
		}
	}

	return decodeRows(sig, values, req.TopK)
}

// decoder returns the function that turns an algorithm's encoded value into
// a query Value.
//
// Keyed by ALGORITHM, not by procedure: internal/procs names the algorithm
// and deliberately holds no codecs, because holding one would drag
// internal/pie's type parameters into a package whose whole purpose is to be
// importable by the planner.
func decoder(algorithm string) (func([]byte) (exec.Value, error), error) {
	switch algorithm {
	case "triegraph.pagerank":
		c := pie.Float64Codec{}
		return func(b []byte) (exec.Value, error) {
			v, err := c.Decode(b)
			return exec.Float(v), err
		}, nil
	case "triegraph.wcc", "triegraph.bfs":
		c := pie.Uint64Codec{}
		return func(b []byte) (exec.Value, error) {
			v, err := c.Decode(b)
			return exec.Int(int64(v)), err
		}, nil
	}
	return nil, fmt.Errorf("server: no decoder for algorithm %q", algorithm)
}

// decodeRows turns the encoded answer into rows of (vid, value).
//
// Vertices come out ASCENDING. Go randomises map iteration and this is what
// a query sees, so an unsorted result would make the same query return its
// rows in a different order every run — which any golden comparison, and any
// user reading two runs side by side, would call a bug.
func decodeRows(sig procs.Signature, values map[uint64][]byte, topK *exec.ProcedureTopK) (exec.ProcedureRows, error) {
	dec, err := decoder(sig.Algorithm)
	if err != nil {
		return nil, err
	}
	verts := make([]uint64, 0, len(values))
	for v := range values {
		verts = append(verts, v)
	}
	slices.Sort(verts)

	rows := make([][]exec.Value, 0, len(verts))
	for _, v := range verts {
		val, err := dec(values[v])
		if err != nil {
			return nil, fmt.Errorf("server: procedure %s: vertex %d: %w", sig.Name, v, err)
		}
		rows = append(rows, []exec.Value{exec.VID(v), val})
	}
	return &sliceRows{rows: applyTopK(rows, topK)}, nil
}

// applyTopK keeps the best K rows by value.
//
// This is the LAST line of defence, not the only one: the fragments are asked
// for their own top K so the coordinator never holds the whole graph, and
// this trims whatever survives the merge. On a single-node run there is one
// fragment and this is the whole of it.
//
// The sort is stable and breaks ties by vertex id, so two runs over the same
// data return the same K rows rather than an arbitrary K of the tied set —
// which would look like a flapping answer to anyone running the query twice.
func applyTopK(rows [][]exec.Value, topK *exec.ProcedureTopK) [][]exec.Value {
	if topK == nil || topK.K <= 0 || int64(len(rows)) <= topK.K {
		return rows
	}
	slices.SortStableFunc(rows, func(a, b []exec.Value) int {
		c := exec.Compare(a[1], b[1])
		if topK.Desc {
			c = -c
		}
		if c != 0 {
			return c
		}
		return exec.Compare(a[0], b[0])
	})
	rows = rows[:topK.K]
	// Back into vertex order: the operator above re-sorts by the query's own
	// ORDER BY, and a result whose row order depends on an internal ranking
	// pass is one nobody can reason about.
	slices.SortFunc(rows, func(a, b []exec.Value) int { return exec.Compare(a[0], b[0]) })
	return rows
}

// sliceRows is a materialised result. It satisfies the cursor contract so
// that a streaming Collect can replace it without changing anything above.
type sliceRows struct {
	rows [][]exec.Value
	pos  int
}

func (s *sliceRows) Next() bool {
	if s.pos >= len(s.rows) {
		return false
	}
	s.pos++
	return true
}
func (s *sliceRows) Row() []exec.Value { return s.rows[s.pos-1] }
func (s *sliceRows) Err() error        { return nil }
func (s *sliceRows) Close()            { s.rows = nil }

// encodeParams turns a call's evaluated arguments into the PIE registry's
// params payload, and lifts maxSupersteps out of the options map.
//
// maxSupersteps is a RUNTIME bound rather than an algorithm knob — it belongs
// to pie.Options, not to PageRank or BFS — so it travels separately rather
// than being encoded into a params blob the algorithm would have to ignore.
func encodeParams(sig procs.Signature, args []any) ([]byte, uint64, error) {
	if len(args) != len(sig.Positional)+1 {
		return nil, 0, fmt.Errorf("server: procedure %s got %d arguments, want %d",
			sig.Name, len(args), len(sig.Positional)+1)
	}
	opts, ok := args[len(args)-1].(map[string]any)
	if !ok {
		return nil, 0, fmt.Errorf("server: procedure %s: the last argument must be an options map, got %T",
			sig.Name, args[len(args)-1])
	}

	var maxSupersteps uint64
	if v, ok := opts["maxSupersteps"]; ok {
		n, err := asInt(v)
		if err != nil {
			return nil, 0, fmt.Errorf("server: procedure %s: maxSupersteps: %w", sig.Name, err)
		}
		if n < 0 {
			return nil, 0, fmt.Errorf("server: procedure %s: maxSupersteps is %d; a negative cap would "+
				"end the run before it began", sig.Name, n)
		}
		maxSupersteps = uint64(n)
	}

	switch sig.Algorithm {
	case "triegraph.pagerank":
		var pr PageRankParams
		if v, ok := opts["damping"]; ok {
			f, err := asFloat(v)
			if err != nil {
				return nil, 0, fmt.Errorf("server: procedure %s: damping: %w", sig.Name, err)
			}
			pr.Damping = f
		}
		if v, ok := opts["tolerance"]; ok {
			f, err := asFloat(v)
			if err != nil {
				return nil, 0, fmt.Errorf("server: procedure %s: tolerance: %w", sig.Name, err)
			}
			pr.Tolerance = f
		}
		b, err := EncodeParams(pr)
		return b, maxSupersteps, err
	case "triegraph.bfs":
		src, err := asInt(args[0])
		if err != nil {
			return nil, 0, fmt.Errorf("server: procedure %s: source: %w", sig.Name, err)
		}
		if src < 0 {
			return nil, 0, fmt.Errorf("server: procedure %s: source vertex is %d", sig.Name, src)
		}
		b, err := EncodeParams(BFSParams{Source: uint64(src)})
		return b, maxSupersteps, err
	}
	return nil, maxSupersteps, nil
}

func asInt(v any) (int64, error) {
	switch t := v.(type) {
	case int64:
		return t, nil
	case int:
		return int64(t), nil
	case float64:
		// A Cypher integer literal parses as int64, but a parameter bound by
		// a JSON client arrives as float64. Accept it only when it is exact:
		// silently truncating 1.5 to a vertex id would run the query against
		// a different vertex than the caller named.
		if float64(int64(t)) != t {
			return 0, fmt.Errorf("%v is not an integer", t)
		}
		return int64(t), nil
	}
	return 0, fmt.Errorf("%T is not an integer", v)
}

func asFloat(v any) (float64, error) {
	switch t := v.(type) {
	case float64:
		return t, nil
	case int64:
		return float64(t), nil
	case int:
		return float64(t), nil
	}
	return 0, fmt.Errorf("%T is not a number", v)
}

// runLocal executes a PIE run in this process over the node's one partition.
func (p *procRunner) runLocal(ctx context.Context, req PIERequest) (map[uint64][]byte, error) {
	build, err := Lookup(req.Algorithm, req.Version)
	if err != nil {
		return nil, err
	}

	pid := pie.PartitionID(p.node.PID())
	etypes, err := p.node.edgeTypes()
	if err != nil {
		return nil, err
	}
	// One moment for the whole run: every superstep reads the store at the
	// same timestamp (0, latest, on an unmanaged store).
	ts, release := p.node.pin()
	defer release()
	// A nil edge-type list is not "every type", it is a cursor that yields
	// nothing — every fragment would see an edgeless graph and the run would
	// converge in one superstep to a plausible wrong answer.
	kvSrc := exec.NewKVCursorSource(p.node.Store(), ts, uint32(pid), etypes)
	defer kvSrc.Close()

	// Read through the Tier-1 snapshot when there is one, exactly as a
	// query does.
	//
	// Without this, every adjacency lookup opens a Badger transaction and
	// iterator PER EDGE TYPE, and PIE's push loop looks a vertex up once
	// per round for as many rounds as its residue takes to decay. Profiled
	// on 31,768 vertices: 93% of the run was goroutine park/unpark and
	// scheduler work-stealing -- pthread_cond_signal 53%, usleep 26% --
	// with the actual cursor reads in single digits. That is the cost of
	// tens of millions of iterator opens, not of reading a graph.
	//
	// The Ring is arena-resident and already built; this is what it is
	// for.
	var src exec.CursorSource = kvSrc
	p.node.snapMu.RLock()
	snap, delta := p.node.snapshot, p.node.delta
	dirty := p.node.dirtySnapshot()
	p.node.snapMu.RUnlock()
	if snap != nil {
		src = exec.NewTieredCursorSource(snap, delta, kvSrc, etypes,
			func(vid uint64) bool { _, ok := dirty[vid]; return ok })
	}

	frag := newNodeFragment(pid, src, p.node, ts)
	runner, err := build(RunConfig{
		RunID: "local", Params: req.Params, Frag: frag, Self: pid,
		All: []pie.PartitionID{pid}, MaxSupersteps: req.MaxSupersteps,
		// In-process transports: one fragment, one InProc exchange, one
		// InProcBarrier. No Place, Dial, LocalServer or Coordinator — a run
		// with a single fragment has no peer to address and no coordinator
		// to report to but itself.
		Local: true,
	})
	if err != nil {
		return nil, err
	}
	if err := runner.Run(ctx); err != nil {
		return nil, err
	}
	// The fragment's own recorded failure outranks a clean return: a cursor
	// error is recorded rather than raised, so a run can finish "successfully"
	// over adjacency it failed to read.
	if err := frag.Err(); err != nil {
		return nil, err
	}
	verts, vals := runner.Values()
	out := make(map[uint64][]byte, len(verts))
	for i, v := range verts {
		out[v] = vals[i]
	}
	return out, nil
}

// nodeFragment is a pie.FragmentView over a single-node server.Node.
//
// Owns is unconditionally true, which is the whole difference from
// storeFragment: a single-node server has one partition and it holds the
// whole graph it knows about, so no vertex is foreign and no boundary
// message is ever produced. OwnerOf is therefore unreachable, and records an
// error rather than guessing if it ever is reached.
type nodeFragment struct {
	pid   pie.PartitionID
	node  *Node
	ts    uint64 // what to read at; 0 for latest
	graph analytics.GraphView

	mu  sync.Mutex
	err error
}

func newNodeFragment(pid pie.PartitionID, src exec.CursorSource, n *Node, ts uint64) *nodeFragment {
	f := &nodeFragment{pid: pid, node: n, ts: ts}
	f.graph = cursorGraph{src: src, record: f.record}
	return f
}

func (f *nodeFragment) Partition() pie.PartitionID { return f.pid }
func (f *nodeFragment) Owns(uint64) bool           { return true }

func (f *nodeFragment) OwnerOf(v uint64) (pie.PartitionID, bool) {
	// Unreachable: Owns is always true, so nothing asks who else owns a
	// vertex. Recording rather than returning a plausible partition keeps it
	// that way — a silent answer here would ship boundary messages a
	// single-node run has nowhere to send.
	f.record(fmt.Errorf("owner of vertex %d requested on a single-partition run", v))
	return 0, false
}

func (f *nodeFragment) Vertices(yield func(v uint64) bool) {
	err := f.node.Store().ViewAt(f.ts, func(x *kv.Txn) error {
		prefix := kv.PartitionTagPrefix(uint32(f.pid), kv.TagVertexStub)
		return x.ScanPrefix(prefix, func(k, _ []byte) error {
			vid, ok := kv.OwnerVID(k)
			if !ok {
				return nil
			}
			if !yield(vid) {
				return kv.ErrStopScan
			}
			return nil
		})
	})
	// ErrStopScan is yield saying "stop" and is not a failure; anything else
	// is, and must be recorded rather than read back as "no vertices".
	if err != nil && err != kv.ErrStopScan {
		f.record(err)
	}
}

func (f *nodeFragment) Graph() analytics.GraphView { return f.graph }

func (f *nodeFragment) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *nodeFragment) record(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = fmt.Errorf("pie: partition %d: %w", f.pid, err)
	}
}

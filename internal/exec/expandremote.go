package exec

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/index"
	"triegraph/internal/rpc"
)

// DefaultExpandBatchRows is how many child rows one batch pulls.
//
// The trade-off is latency against round trips: a bigger batch means fewer
// requests but a longer wait before the first row leaves this operator, and
// more adjacency held at once. 512 is a block big enough that per-request
// overhead disappears and small enough that a batch of hub vertices does
// not usually need the frame-splitting path in remote below.
const DefaultExpandBatchRows = 512

// BatchExpander answers many vertices at once.
//
// The returned map holds one entry per REQUESTED vid, including vids with
// no neighbours — an absent entry and an empty one must not be confused,
// because the first would let a dropped response read as a vertex with no
// edges.
type BatchExpander interface {
	ExpandBatch(ctx context.Context, vids []uint64, out bool) (map[uint64][]uint64, error)
}

// ExpandRemote is Expand, batched.
//
// It pulls a block of rows from its child, asks for every distinct source
// vertex in that block at once, and then fans each row out against the
// answer. This is the shape spec §8.6 requires: messages cross a partition
// boundary once per batch, never once per vertex and never once per edge.
//
// It is exactly equivalent to Expand over the same adjacency. That is a
// requirement, not an aspiration — see TestExpandRemoteMatchesExpand.
type ExpandRemote struct {
	child Operator
	be    BatchExpander
	varS  string
	varD  string
	ctx   context.Context

	reverse bool
	both    bool

	batchRows int

	// rows is the current block, adj its answer. Both are replaced whole on
	// each refill.
	rows []Row
	adj  map[uint64][]uint64

	ri  int // row within rows
	ni  int // neighbour within the current row's list
	row Row

	err  error
	done bool
}

var _ Operator = (*ExpandRemote)(nil)

func NewExpandRemote(child Operator, be BatchExpander, varS, varD string) *ExpandRemote {
	return &ExpandRemote{child: child, be: be, varS: varS, varD: varD,
		ctx: context.Background(), batchRows: DefaultExpandBatchRows}
}

// NewExpandRemoteIn binds dst from the IN-adjacency.
func NewExpandRemoteIn(child Operator, be BatchExpander, varS, varD string) *ExpandRemote {
	e := NewExpandRemote(child, be, varS, varD)
	e.reverse = true
	return e
}

// NewExpandRemoteBoth binds dst from the union of both adjacencies — an
// undirected relationship. The union is deduplicated: a vertex reachable
// both ways binds once, or every undirected pattern doubles.
func NewExpandRemoteBoth(child Operator, be BatchExpander, varS, varD string) *ExpandRemote {
	e := NewExpandRemote(child, be, varS, varD)
	e.both = true
	return e
}

// WithContext ties the operator's requests to a query's context, so a
// cancelled query stops asking partitions for adjacency it will not use.
func (e *ExpandRemote) WithContext(ctx context.Context) *ExpandRemote {
	e.ctx = ctx
	return e
}

func (e *ExpandRemote) Next() bool {
	if e.err != nil {
		return false
	}
	for {
		// Emit from the block we already have.
		for e.ri < len(e.rows) {
			src, ok := e.rows[e.ri][e.varS].AsVID()
			if !ok {
				e.err = fmt.Errorf("exec: ExpandRemote: %q is not a vertex binding (%v)",
					e.varS, e.rows[e.ri][e.varS])
				return false
			}
			ns := e.adj[src]
			if e.ni < len(ns) {
				e.row = e.rows[e.ri].clone()
				e.row[e.varD] = VID(ns[e.ni])
				e.ni++
				return true
			}
			// This row is spent. A vertex with no neighbours contributes
			// nothing: Expand is an inner join, and emitting a null-bound
			// row here would change what the query means.
			e.ri++
			e.ni = 0
		}
		if e.done {
			return false
		}
		if !e.refill() {
			return false
		}
	}
}

// refill pulls the next block of child rows and resolves it in one request.
func (e *ExpandRemote) refill() bool {
	e.rows = e.rows[:0]
	e.ri, e.ni = 0, 0

	// distinct keeps the request small; the rows list keeps the output
	// right. A vertex bound by two rows is ASKED once and EMITTED twice.
	seen := map[uint64]struct{}{}
	vids := make([]uint64, 0, e.batchRows)
	for len(e.rows) < e.batchRows && e.child.Next() {
		r := e.child.Row()
		e.rows = append(e.rows, r)
		if v, ok := r[e.varS].AsVID(); ok {
			if _, dup := seen[v]; !dup {
				seen[v] = struct{}{}
				vids = append(vids, v)
			}
		}
	}
	if err := e.child.Err(); err != nil {
		e.err = err
		return false
	}
	if len(e.rows) < e.batchRows {
		e.done = true
	}
	if len(e.rows) == 0 {
		return false
	}

	adj, err := e.expand(e.ctx, vids)
	if err != nil {
		e.err = err
		return false
	}
	e.adj = adj
	return true
}

// expand resolves one batch, honouring the direction.
func (e *ExpandRemote) expand(ctx context.Context, vids []uint64) (map[uint64][]uint64, error) {
	if !e.both {
		return e.be.ExpandBatch(ctx, vids, !e.reverse)
	}
	out, err := e.be.ExpandBatch(ctx, vids, true)
	if err != nil {
		return nil, err
	}
	in, err := e.be.ExpandBatch(ctx, vids, false)
	if err != nil {
		return nil, err
	}
	merged := make(map[uint64][]uint64, len(vids))
	for _, v := range vids {
		merged[v] = union(out[v], in[v])
	}
	return merged, nil
}

// union merges two sorted, deduplicated lists into one.
func union(a, b []uint64) []uint64 {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	out := make([]uint64, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

func (e *ExpandRemote) Row() Row { return e.row }

func (e *ExpandRemote) Err() error {
	if e.err != nil {
		return e.err
	}
	return e.child.Err()
}

func (e *ExpandRemote) Close() {
	e.rows = nil
	e.adj = nil
	e.child.Close()
}

// RoutedBatchExpander answers a batch by splitting it across partitions.
//
// One request per partition per batch. Vertices this node owns never leave
// the process; the rest are grouped by the node that serves them and asked
// concurrently, because the groups are independent and doing them in turn
// would make the batch as slow as the sum of its parts.
type RoutedBatchExpander struct {
	loc    Locator
	dial   Dialer
	local  LocalSources
	etypes []uint16
	// readTS is the timestamp every remote expansion is served at. See
	// SetReadTS.
	readTS uint64
}

var _ BatchExpander = (*RoutedBatchExpander)(nil)

// SetReadTS fixes the timestamp every remote expansion is served at.
//
// One timestamp for the whole traversal is what stops it seeing a write
// that landed on one partition while it was reading another. Zero leaves
// every partition at its own latest, which is the pre-managed behaviour
// and the only thing an unmanaged store can do.
func (r *RoutedBatchExpander) SetReadTS(ts uint64) { r.readTS = ts }

func NewRoutedBatchExpander(loc Locator, dial Dialer, local LocalSources,
	etypes []uint16) *RoutedBatchExpander {
	return &RoutedBatchExpander{loc: loc, dial: dial, local: local, etypes: etypes}
}

// batchGroup is one partition's share of a batch.
type batchGroup struct {
	loc  Location
	vids []uint64
}

func (r *RoutedBatchExpander) ExpandBatch(ctx context.Context, vids []uint64,
	out bool) (map[uint64][]uint64, error) {
	groups := map[uint32]*batchGroup{}
	for _, v := range vids {
		l, err := r.loc.Locate(v)
		if err != nil {
			return nil, fmt.Errorf("exec: route vertex %d: %w", v, err)
		}
		g, ok := groups[l.PID]
		if !ok {
			g = &batchGroup{loc: l}
			groups[l.PID] = g
		}
		g.vids = append(g.vids, v)
	}

	var (
		mu     sync.Mutex
		result = make(map[uint64][]uint64, len(vids))
		wg     sync.WaitGroup
		errs   []error
	)
	for _, g := range groups {
		wg.Add(1)
		go func(g *batchGroup) {
			defer wg.Done()
			part, err := r.one(ctx, g, out)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			for k, v := range part {
				result[k] = v
			}
		}(g)
	}
	wg.Wait()
	if len(errs) > 0 {
		// The first failure is the answer. Continuing with a partial map
		// would return a result set that is short but looks complete — the
		// exact failure this whole milestone is written to avoid.
		return nil, errs[0]
	}
	return result, nil
}

// one resolves a single partition's share.
func (r *RoutedBatchExpander) one(ctx context.Context, g *batchGroup, out bool) (map[uint64][]uint64, error) {
	if g.loc.Local {
		return r.localBatch(g, out)
	}
	cl, err := r.dial.Expansion(g.loc.Node)
	if err != nil {
		return nil, fmt.Errorf("exec: reach node %d: %w", g.loc.Node, err)
	}
	return r.remote(ctx, cl, g.loc.PID, g.vids, out)
}

// localBatch reads this node's own share without a round trip.
func (r *RoutedBatchExpander) localBatch(g *batchGroup, out bool) (map[uint64][]uint64, error) {
	src, ok := r.local.SourceFor(g.loc.PID)
	if !ok {
		return nil, fmt.Errorf(
			"exec: partition %d routes here but this node does not serve it", g.loc.PID)
	}
	res := make(map[uint64][]uint64, len(g.vids))
	for _, v := range g.vids {
		var c index.Cursor
		if out {
			c = src.Out(v)
		} else {
			c = src.In(v)
		}
		var ns []uint64
		for !c.AtEnd() {
			ns = append(ns, c.Key())
			c.Next()
		}
		err := c.Err()
		c.Close()
		if err != nil {
			return nil, err
		}
		// Always an entry, even when empty: an absent entry is
		// indistinguishable from a dropped response.
		res[v] = ns
	}
	return res, nil
}

// remote issues one ExpandBatch, halving the request if the response does
// not fit in a frame.
//
// ResourceExhausted here is not a failure, it is a batch of hubs. Halving
// always terminates: the server caps one vertex at MaxNeighboursPerVertex
// (1M), which is 8 MiB packed and fits the 32 MiB frame on its own.
func (r *RoutedBatchExpander) remote(ctx context.Context, cl rpc.ExpansionClient,
	pid uint32, vids []uint64, out bool) (map[uint64][]uint64, error) {
	etypes := make([]uint32, 0, len(r.etypes))
	for _, e := range r.etypes {
		etypes = append(etypes, uint32(e))
	}
	cctx, cancel := unaryCallCtx(ctx)
	resp, err := cl.ExpandBatch(cctx, &rpc.ExpandBatchRequest{
		Pid: pid, Out: out, Etypes: etypes, Vids: vids, ReadTs: r.readTS,
	})
	cancel()
	if status.Code(err) == codes.ResourceExhausted && len(vids) > 1 {
		half := len(vids) / 2
		left, lerr := r.remote(ctx, cl, pid, vids[:half], out)
		if lerr != nil {
			return nil, lerr
		}
		right, rerr := r.remote(ctx, cl, pid, vids[half:], out)
		if rerr != nil {
			return nil, rerr
		}
		for k, v := range right {
			left[k] = v
		}
		return left, nil
	}
	if err != nil {
		return nil, fmt.Errorf("exec: expand batch on partition %d: %w", pid, err)
	}
	if msg := resp.GetError(); msg != "" {
		return nil, fmt.Errorf("exec: expand batch on partition %d: %s", pid, msg)
	}
	res := make(map[uint64][]uint64, len(vids))
	for _, ve := range resp.GetExpansions() {
		res[ve.GetVid()] = ve.GetNeighbours()
	}
	// Every requested vertex must come back. A missing one would read as a
	// vertex with no edges, which is a valid answer and therefore invisible.
	for _, v := range vids {
		if _, ok := res[v]; !ok {
			return nil, fmt.Errorf(
				"exec: partition %d answered a batch without vertex %d", pid, v)
		}
	}
	return res, nil
}

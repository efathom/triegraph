package exec

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"triegraph/internal/index"
	"triegraph/internal/rpc"
)

// Location is where a vertex's adjacency lives.
type Location struct {
	// PID is the partition that owns the vertex.
	PID uint32
	// Node is the store to ask. Advisory: it comes from PD's view of who
	// leads the partition, which trails reality by a heartbeat. For a read
	// that is acceptable — a stale answer routes to a follower, which
	// serves from its own applied index.
	Node uint64
	// Local is true when this process serves PID itself.
	Local bool
}

// Locator answers "which partition owns this vertex, and who serves it".
//
// An interface, not *pd.Client, for two reasons: exec has no business
// knowing about the placement driver, and a routing decision is far easier
// to test against a function than against a directory.
type Locator interface {
	Locate(vid uint64) (Location, error)
	// Partitions lists every partition in the cluster with the node that
	// serves it, ascending by partition id.
	//
	// An anchor scan needs this and an expansion does not: an expansion
	// starts from a vertex, so the directory can name one partition, but a
	// scan has no vertex to route by and must ask them all. Leaving it out
	// is how a distributed query comes to return only the anchors that
	// happened to live where it was planned.
	Partitions() []Location
}

// Dialer produces an expansion stub for a node.
type Dialer interface {
	Expansion(node uint64) (rpc.ExpansionClient, error)
}

// LocalSources hands out the cursor source for a partition this node serves.
// A node may serve several partitions, and each has its own keyspace.
type LocalSources interface {
	SourceFor(pid uint32) (CursorSource, bool)
}

// VertexScanner lists a label's vertices across the whole cluster.
type VertexScanner interface {
	ScanLabel(label uint16) ([]uint64, error)
}

// unaryCallCtx is the context one unary expansion RPC runs under: the
// query's, with a deadline of rpc.MaxDeadline added when it has none.
//
// The expansion server refuses a unary call without a deadline (spec
// §11.4), and a query's context often has none -- a Bolt session's never
// does -- so without this every remote scan, batch expansion and metadata
// fetch of such a query fails. MaxDeadline is also the most the server
// allows a call, and it leaves the server's read gate (rpc.ReadGateTimeout,
// shorter) room to answer with its own error first.
func unaryCallCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, rpc.MaxDeadline)
}

// LocalLabels reads a label's vertices from a partition this node serves.
type LocalLabels interface {
	LabelVertices(pid uint32, label uint16) ([]uint64, error)
}

// RoutedScanner answers an anchor scan by asking every partition.
//
// Every partition, not every node: partitions are disjoint by vertex-id
// range, so their answers are disjoint too and the union needs no
// deduplication. Sorted afterwards, because the operator above binds them
// in order and an unsorted anchor list makes a query's row order depend on
// map iteration.
type RoutedScanner struct {
	ctx   context.Context
	loc   Locator
	dial  Dialer
	local LocalLabels
	// readTS is the timestamp remote partitions are scanned at. See
	// SetReadTS.
	readTS uint64
}

var _ VertexScanner = (*RoutedScanner)(nil)

func NewRoutedScanner(ctx context.Context, loc Locator, dial Dialer, local LocalLabels) *RoutedScanner {
	return &RoutedScanner{ctx: ctx, loc: loc, dial: dial, local: local}
}

// SetReadTS fixes the timestamp every remote partition is scanned at, and
// settled at first by the node serving it. Zero is latest. The local
// partitions are LocalLabels' to read at the same one.
func (r *RoutedScanner) SetReadTS(ts uint64) { r.readTS = ts }

func (r *RoutedScanner) ScanLabel(label uint16) ([]uint64, error) {
	parts := r.loc.Partitions()
	var (
		mu   sync.Mutex
		out  []uint64
		errs []error
		wg   sync.WaitGroup
	)
	for _, l := range parts {
		wg.Add(1)
		go func(l Location) {
			defer wg.Done()
			vids, err := r.scanOne(l, label)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			out = append(out, vids...)
		}(l)
	}
	wg.Wait()
	if len(errs) > 0 {
		// A partial scan is worse than no scan: it is a result set that is
		// short but looks complete.
		return nil, errs[0]
	}
	slices.Sort(out)
	return out, nil
}

func (r *RoutedScanner) scanOne(l Location, label uint16) ([]uint64, error) {
	if l.Local {
		vids, err := r.local.LabelVertices(l.PID, label)
		if err != nil {
			return nil, fmt.Errorf("exec: scan partition %d: %w", l.PID, err)
		}
		return vids, nil
	}
	cl, err := r.dial.Expansion(l.Node)
	if err != nil {
		return nil, fmt.Errorf("exec: reach node %d: %w", l.Node, err)
	}
	ctx, cancel := unaryCallCtx(r.ctx)
	defer cancel()
	resp, err := cl.ScanLabel(ctx, &rpc.ScanLabelRequest{Pid: l.PID, Label: uint32(label), ReadTs: r.readTS})
	if err != nil {
		return nil, fmt.Errorf("exec: scan partition %d on node %d: %w", l.PID, l.Node, err)
	}
	if msg := resp.GetError(); msg != "" {
		return nil, fmt.Errorf("exec: scan partition %d on node %d: %s", l.PID, l.Node, msg)
	}
	return resp.GetVids(), nil
}

// RoutedCursorSource opens a cursor wherever its vertex lives.
//
// It is a drop-in for KVCursorSource — plan.Env takes a CursorSource, so
// every operator becomes correct across partitions without knowing that
// anything changed. It is ALSO the slow path: one remote vertex is one
// stream, and an expansion over ten thousand boundary vertices is ten
// thousand of them. ExpandRemote exists so the planner does not emit that
// shape when it can batch instead. This source stays as the fallback for
// expansions that cannot be batched — LTJ seeks to positions it computes
// from the other legs' answers, so it cannot be resolved ahead of time —
// and as the reference ExpandRemote is tested against.
type RoutedCursorSource struct {
	ctx    context.Context
	loc    Locator
	dial   Dialer
	local  LocalSources
	etypes []uint16
	// readTS is the timestamp remote cursors read at. See SetReadTS.
	readTS uint64

	mu     sync.Mutex
	serial uint64
	open   map[uint64]index.Cursor
}

var _ CursorSource = (*RoutedCursorSource)(nil)
var _ TypedCursorSource = (*RoutedCursorSource)(nil)

func NewRoutedCursorSource(ctx context.Context, loc Locator, dial Dialer,
	local LocalSources, etypes []uint16) *RoutedCursorSource {
	return &RoutedCursorSource{ctx: ctx, loc: loc, dial: dial, local: local,
		etypes: etypes, open: map[uint64]index.Cursor{}}
}

// SetReadTS fixes the timestamp every remote cursor reads at, and is
// settled at first by the node serving it. Zero is latest. Local partitions
// are read through LocalSources, which carries its own.
func (s *RoutedCursorSource) SetReadTS(ts uint64) { s.readTS = ts }

func (s *RoutedCursorSource) Out(vid uint64) index.Cursor { return s.cursor(vid, true, s.etypes) }
func (s *RoutedCursorSource) In(vid uint64) index.Cursor  { return s.cursor(vid, false, s.etypes) }

// OutTyped restricts the out-adjacency to types. Empty types means every
// type the source carries — the same cursor Out returns.
func (s *RoutedCursorSource) OutTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, true, types)
}

// InTyped restricts the in-adjacency to types. Empty types means every
// type the source carries — the same cursor In returns.
func (s *RoutedCursorSource) InTyped(vid uint64, types []uint16) index.Cursor {
	if len(types) == 0 {
		types = s.etypes
	}
	return s.cursor(vid, false, types)
}

func (s *RoutedCursorSource) cursor(vid uint64, out bool, etypes []uint16) index.Cursor {
	l, err := s.loc.Locate(vid)
	if err != nil {
		// NOT an empty cursor. A vertex nothing owns means the directory
		// and reality disagree, and reporting it as "no neighbours" turns
		// a routing bug into a result set that is short but looks fine.
		return index.NewErrCursor(fmt.Errorf("exec: route vertex %d: %w", vid, err))
	}
	if l.Local {
		src, ok := s.local.SourceFor(l.PID)
		if !ok {
			return index.NewErrCursor(fmt.Errorf(
				"exec: vertex %d routes to partition %d, which this node does not serve", vid, l.PID))
		}
		// The local source carries the plan-wide union; restrict it to the
		// leg's types so a [:A] leg does not scan [:B] on this partition.
		if len(etypes) > 0 {
			if ts, ok := src.(TypedCursorSource); ok {
				if out {
					return ts.OutTyped(vid, etypes)
				}
				return ts.InTyped(vid, etypes)
			}
		}
		if out {
			return src.Out(vid)
		}
		return src.In(vid)
	}
	cl, err := s.dial.Expansion(l.Node)
	if err != nil {
		return index.NewErrCursor(fmt.Errorf("exec: reach node %d: %w", l.Node, err))
	}
	return s.track(OpenRemoteCursor(s.ctx, cl, l.PID, vid, out, etypes, s.readTS))
}

// track registers a remote cursor so Close can release one the caller
// abandoned. Only remote cursors are tracked: a local one is the local
// source's to account for, and KVCursorSource already does.
func (s *RoutedCursorSource) track(c index.Cursor) index.Cursor {
	s.mu.Lock()
	s.serial++
	id := s.serial
	s.open[id] = c
	s.mu.Unlock()
	return &routedCursor{Cursor: c, src: s, id: id}
}

type routedCursor struct {
	index.Cursor
	src  *RoutedCursorSource
	id   uint64
	done bool
}

func (c *routedCursor) Close() {
	if c.done {
		return
	}
	c.done = true
	c.src.mu.Lock()
	delete(c.src.open, c.id)
	c.src.mu.Unlock()
	c.Cursor.Close()
}

// Close releases every remote cursor still open.
//
// This is not tidiness. An abandoned remote cursor holds a gRPC stream, and
// the far side holds a Badger iterator inside a read transaction for as
// long as that stream lives. A query with LIMIT abandons cursors by design,
// so without this a `LIMIT 1` over a remote expansion pins a read
// transaction on another machine until the connection drops.
func (s *RoutedCursorSource) Close() {
	s.mu.Lock()
	live := make([]index.Cursor, 0, len(s.open))
	for _, c := range s.open {
		live = append(live, c)
	}
	s.open = map[uint64]index.Cursor{}
	s.mu.Unlock()
	index.CloseAll(live)
}

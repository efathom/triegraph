package exec

import (
	"context"
	"fmt"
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

	mu     sync.Mutex
	serial uint64
	open   map[uint64]index.Cursor
}

var _ CursorSource = (*RoutedCursorSource)(nil)

func NewRoutedCursorSource(ctx context.Context, loc Locator, dial Dialer,
	local LocalSources, etypes []uint16) *RoutedCursorSource {
	return &RoutedCursorSource{ctx: ctx, loc: loc, dial: dial, local: local,
		etypes: etypes, open: map[uint64]index.Cursor{}}
}

func (s *RoutedCursorSource) Out(vid uint64) index.Cursor { return s.cursor(vid, true) }
func (s *RoutedCursorSource) In(vid uint64) index.Cursor  { return s.cursor(vid, false) }

func (s *RoutedCursorSource) cursor(vid uint64, out bool) index.Cursor {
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
		if out {
			return src.Out(vid)
		}
		return src.In(vid)
	}
	cl, err := s.dial.Expansion(l.Node)
	if err != nil {
		return index.NewErrCursor(fmt.Errorf("exec: reach node %d: %w", l.Node, err))
	}
	return s.track(OpenRemoteCursor(s.ctx, cl, l.PID, vid, out, s.etypes))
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

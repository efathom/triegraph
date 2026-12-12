package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"triegraph/internal/analytics"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
)

// OpenFragment prepares one partition's storage-backed view for a PIE run.
//
// On a managed store the view is the partition AS OF tsRead. The partition
// is settled there first (cluster.Node.Settle), as a query's read gate
// does, so no transaction that could still commit at or below tsRead is
// half seen; and every read is at tsRead, so it stays the same view for
// every superstep, and the same moment on every partition of the run.
//
// On an unmanaged store there are no timestamps to read at, and tsRead is
// an ordering token: it forces the caller to obtain a timestamp from PD
// BEFORE this call. ReadBarrier then blocks until THIS replica has applied
// everything the group had committed when the barrier was issued, which
// covers every commit at or below tsRead. Reads after it are local-latest:
// at least as fresh as tsRead, not pinned to it. Get the order backwards --
// barrier first, tsRead taken after -- and a fragment can open against a
// replica that has not yet applied a commit tsRead should have covered.
//
// src is an already-built exec.CursorSource that the caller constructs
// before this call, at FragmentTS(n, tsRead). OpenFragment has no way to verify it was opened
// consistently with tsRead; that, too, is on the caller.
//
// own resolves the owner of a vertex this fragment does not hold, so a
// multi-partition run can actually emit boundary messages instead of
// silently dropping them (see storeFragment.OwnerOf).
func OpenFragment(ctx context.Context, n *cluster.Node, src exec.CursorSource,
	pid pie.PartitionID, tsRead uint64, own OwnerResolver) (pie.FragmentView, error) {

	if tsRead == 0 {
		return nil, fmt.Errorf("pie: fragment for partition %d opened without a read timestamp", pid)
	}
	if own == nil {
		return nil, fmt.Errorf("pie: fragment for partition %d opened without an owner resolver", pid)
	}
	ts := FragmentTS(n, tsRead)
	var err error
	if ts != 0 {
		err = n.Settle(ctx, uint32(pid), ts)
	} else {
		err = n.ReadBarrier(ctx, uint32(pid))
	}
	if err != nil {
		return nil, fmt.Errorf("pie: fragment for partition %d: %w", pid, err)
	}
	rng, err := n.Range(uint32(pid))
	if err != nil {
		return nil, fmt.Errorf("pie: fragment for partition %d: range: %w", pid, err)
	}
	f := &storeFragment{
		pid:  pid,
		node: n,
		ts:   ts,
		rng:  rng,
		own:  own,
	}
	// cursorGraph gets a back-reference to the fragment so a cursor failure
	// (see OutDegree/OutNeighbors/InNeighbors below) can be recorded on
	// f.err the same way OwnerOf's resolver failures are, instead of having
	// nowhere to go.
	f.graph = cursorGraph{src: src, record: f.recordCursorErr}
	return f, nil
}

// FragmentTS is the timestamp a run's fragments read at, given the run's
// read timestamp: tsRead on a managed store, 0 (latest) on an unmanaged
// one.
func FragmentTS(n *cluster.Node, tsRead uint64) uint64 {
	if !n.Store().Managed() {
		return 0
	}
	return tsRead
}

// OwnerResolver names the partition holding a vertex this fragment does not
// own.
//
// Backed in production by the PD directory's Route, the same path
// pdLocator.Locate (distributed.go) already uses — this is existing,
// exercised routing, not a second implementation of it.
type OwnerResolver interface {
	OwnerOf(vid uint64) (pie.PartitionID, error)
}

var _ pie.FragmentView = (*storeFragment)(nil)

// storeFragment is the storage-backed pie.FragmentView: it reads a live
// cluster.Node instead of an in-memory map, behind the ts_read gate
// OpenFragment enforces.
type storeFragment struct {
	pid   pie.PartitionID
	node  *cluster.Node
	ts    uint64 // what to read at; 0 for latest
	rng   kv.VIDRange
	graph cursorGraph
	own   OwnerResolver
	// err is sticky: the first resolver or scan failure wins, so the error
	// names the vertex (or partition) that actually started the trouble
	// rather than whichever one happened to fail last. Runtime checks Err()
	// after PEval and each IncEval and aborts the run when it is non-nil.
	//
	// Guarded by mu: OwnerOf, Vertices, recordErr, and Err all take it.
	// Runtime.Run iterates fragments sequentially today, but InProc and
	// PieServer are already mutex-protected so fragments CAN run in
	// parallel, and parallelising the superstep loop would otherwise race
	// concurrent writes to this field with nothing in -race coverage to
	// catch it.
	mu  sync.Mutex
	err error
}

func (f *storeFragment) Partition() pie.PartitionID { return f.pid }

// Owns is a range test, not a membership lookup (ruling R14). Partitions
// are disjoint vertex-id ranges — kv.OwnerVID is exactly what a split moves
// rows by — so Node.Range(pid) already IS the ownership record, resolved
// once when the fragment opened. Materialising every owned vertex into a
// set would scan the whole partition to recompute an answer the range
// already gives, and that set would go stale the moment a vertex is
// created after the fragment opens.
func (f *storeFragment) Owns(v uint64) bool { return f.rng.Contains(v) }

// OwnerOf resolves a non-local vertex through the directory (own, wired in
// by OpenFragment).
//
// A resolver failure is RECORDED rather than reported as "not owned":
// pie.FragmentView has no third state for "unknown", and maxid.go's spread
// does nothing when ok is false — the boundary edge would be silently
// dropped, and a multi-partition run would converge immediately to a
// partition-local answer that looks like a clean fixpoint. Recording the
// failure on f.err instead gives Runtime something to check: it calls Err()
// after PEval and every IncEval and aborts the run when it is non-nil, so
// the wrong answer above turns into a visible failure instead of a silent
// one.
//
// The first failure wins (f.err set only when still nil) so the recorded
// error names the vertex that actually started the trouble, not whichever
// lookup happened to fail last across a superstep that may resolve many.
func (f *storeFragment) OwnerOf(v uint64) (pie.PartitionID, bool) {
	p, err := f.own.OwnerOf(v)
	if err != nil {
		f.mu.Lock()
		if f.err == nil {
			f.err = fmt.Errorf("resolve owner of vertex %d: %w", v, err)
		}
		f.mu.Unlock()
		return 0, false
	}
	return p, true
}

// Vertices enumerates this partition's actual vertices by scanning the
// vertex-stub rows (kv.TagVertexStub) — the one row that exists exactly
// when CreateVertex has run for that id. The owning range says which ids
// COULD live here; a partition's allocated ids are not contiguous from Lo,
// so only a scan of what actually exists answers "which ones DO".
//
// It re-reads the store on every call rather than caching. On a managed
// store every call reads at the run's timestamp and returns the same set.
// On an unmanaged one it reads latest, and two calls within a run can
// return different sets if a vertex is created between them: an algorithm
// must not assume a constant vertex count across supersteps.
//
// The scan runs inside one Node.Read, so a caller that stops early (yield
// returns false) is cheap: returning kv.ErrStopScan unwinds the underlying
// iterator without reading the rest of the partition.
//
// A scan failure IS recorded now, on f.err (first-error-wins, same guard
// OwnerOf uses): Vertices itself still can't return an error — the
// pie.FragmentView signature is unchanged — but Runtime checks Err() right
// after PEval, which is exactly when Vertices runs, so a genuine Badger/
// ScanPrefix failure aborts the run instead of quietly building State.Value
// over a truncated vertex set that then looks like a clean fixpoint.
func (f *storeFragment) Vertices(yield func(v uint64) bool) {
	// Read's error covers two cases this signature cannot tell apart, so
	// name the one that's intentional: kv.ErrStopScan is yield saying
	// "stop", which ScanPrefix returns unwrapped by design (see its doc).
	// Anything else is a genuine ScanPrefix/Badger failure and is recorded
	// on f.err below, surfacing through Err().
	read := f.node.Read
	if f.ts != 0 {
		read = func(pid uint32, fn func(*kv.Txn) error) error { return f.node.ReadAt(f.ts, pid, fn) }
	}
	err := read(uint32(f.pid), func(x *kv.Txn) error {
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
	if err != nil && !errors.Is(err, kv.ErrStopScan) {
		f.mu.Lock()
		if f.err == nil {
			f.err = fmt.Errorf("pie: partition %d: scan vertices: %w", f.pid, err)
		}
		f.mu.Unlock()
	}
}

func (f *storeFragment) Graph() analytics.GraphView { return f.graph }

// recordCursorErr is cursorGraph's error sink for a cluster-backed fragment:
// first-error-wins, under the same mutex OwnerOf and Vertices use.
func (f *storeFragment) recordCursorErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = fmt.Errorf("pie: partition %d: cursor: %w", f.pid, err)
	}
}

// Err reports the first failure this fragment recorded: a resolver failure
// from OwnerOf, a scan failure from Vertices, or a cursor failure from
// cursorGraph's OutDegree/OutNeighbors/InNeighbors (see each's doc comment for why that
// failure must be recorded rather than reported as a false-but-plausible
// answer — "not owned", "no vertices", or "zero-degree").
func (f *storeFragment) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

var _ analytics.GraphView = cursorGraph{}

// cursorGraph adapts exec.CursorSource — the cursor-per-vertex abstraction
// the query engine already speaks — to analytics.GraphView, rather than
// introducing a second adjacency interface for the PIE runtime alone.
//
// frag is a back-reference to the owning storeFragment, set by OpenFragment.
// It exists so a cursor failure below can be recorded on frag.err — the
// same sticky, first-error-wins field OwnerOf uses — and so surface through
// FragmentView.Err() instead of having nowhere to go.
type cursorGraph struct {
	src exec.CursorSource
	// record sinks a cursor failure into whatever owns this graph.
	//
	// A function rather than a *storeFragment back-reference, because there
	// are two kinds of fragment now: the cluster-backed one below, and the
	// single-node one internal/server/procrunner.go builds for an in-process
	// run. Both need the SAME discipline — a cursor error recorded rather
	// than read back as "this vertex has no neighbours" — and duplicating it
	// is how the two would drift.
	record func(error)
}

// A fresh index.Cursor is already positioned at its first element (per the
// Cursor contract in internal/index), so iteration is "read Key, then
// Next", not "Next, then read Key" — the latter would silently skip the
// first neighbor.
//
// All three methods below (OutDegree, OutNeighbors, InNeighbors) call
// c.Err() after the loop and record any failure on frag.err.
// internal/index/cursor.go is explicit that every consumer MUST do this:
// "an exhausted cursor and a failed cursor are indistinguishable from AtEnd
// alone... otherwise a storage error reads back as 'this vertex has no
// neighbours'" — which is exactly the failure this closes.
// analytics.GraphView's OutDegree still returns a bare int and
// OutNeighbors/InNeighbors's yield still has no error parameter, so the
// failure can't be reported through this call's return value; recording it
// on the fragment is what makes it visible at all, the same one layer down
// that OpenFragment's ts_read gate protects. Runtime checks
// FragmentView.Err() after PEval and every IncEval — exactly when this
// runs — so a cursor failure now aborts the run instead of a boundary
// vertex silently reading back as zero-degree, or (for InNeighbors) a
// component boundary silently reading back as having no in-edge at all
// (see storeFragment.err's field comment for the concurrency caveat, and
// Vertices above for the same pattern).
func (g cursorGraph) OutDegree(v uint64) int {
	c := g.src.Out(v)
	defer c.Close()
	n := 0
	for ; !c.AtEnd(); c.Next() {
		n++
	}
	g.recordErr(c.Err())
	return n
}

func (g cursorGraph) OutNeighbors(v uint64, yield func(w uint64) bool) {
	c := g.src.Out(v)
	defer c.Close()
	for ; !c.AtEnd(); c.Next() {
		if !yield(c.Key()) {
			g.recordErr(c.Err())
			return
		}
	}
	g.recordErr(c.Err())
}

// InNeighbors mirrors OutNeighbors exactly, over g.src.In instead of
// g.src.Out: same iteration shape, same recordErr on both the early-stop and
// completion paths. WCC needs this because it treats edges as undirected —
// see GraphView.InNeighbors's doc comment (fora.go) for what goes wrong
// without it.
func (g cursorGraph) InNeighbors(v uint64, yield func(w uint64) bool) {
	c := g.src.In(v)
	defer c.Close()
	for ; !c.AtEnd(); c.Next() {
		if !yield(c.Key()) {
			g.recordErr(c.Err())
			return
		}
	}
	g.recordErr(c.Err())
}

// recordErr forwards err's first non-nil occurrence to the owner, matching
// OwnerOf's and Vertices's first-error-wins guard.
func (g cursorGraph) recordErr(err error) {
	if err == nil {
		return
	}
	g.record(err)
}

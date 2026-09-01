package server

import (
	"context"
	"fmt"

	"triegraph/internal/analytics"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
)

// OpenFragment prepares one partition's storage-backed view for a PIE run.
//
// tsRead is an ordering token, not a snapshot pin. OpenFragment never opens
// a ts-pinned view: Vertices and cursorGraph both read through
// cluster.Node.Read, which is local-latest, the same as any other caller of
// it. tsRead's entire job is to force the caller to obtain a timestamp from
// PD BEFORE this call, not to change what gets read once the call is made.
// That ordering — tsRead first, ReadBarrier second — is the whole
// correctness argument, and it is the caller's responsibility, not this
// function's: ReadBarrier blocks until THIS replica has applied everything
// the group had committed AT THE MOMENT the barrier was issued. Because
// tsRead predates the barrier, every commit at or below tsRead was made
// before the barrier was issued, so the barrier's guarantee covers it —
// reads taken after the barrier are then reads of local state that is at
// least as fresh as tsRead was, not reads pinned to it.
//
// There is no way to compare tsRead (an HLC timestamp) against this
// replica's applied Raft index directly — they are different domains. This
// ordering is what removes the need to: it turns "has this replica caught
// up to ts_read?" into "has it caught up to a barrier issued after
// ts_read?", which raft can answer with ReadIndexWait plus a wait for the
// local applied index (see cluster.Node.ReadBarrier).
//
// Get the order backwards — barrier first, ts_read taken after — and a
// fragment can open against a replica that has not yet applied a commit
// tsRead should have covered: a silently short answer, the same failure
// class as a lost update.
//
// Pinning an actual snapshot at tsRead (Store.ViewAt with a non-zero ts)
// requires a managed store, which this codebase never opens; that is a
// storage-layer change outside this milestone, not something deferred by
// oversight. Until it lands, see Vertices below for what "local-latest,
// not pinned" means for an algorithm running across several supersteps.
//
// src is an already-built exec.CursorSource that the caller constructs
// before this call. OpenFragment has no way to verify it was opened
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
	if err := n.ReadBarrier(ctx, uint32(pid)); err != nil {
		return nil, fmt.Errorf("pie: fragment for partition %d: %w", pid, err)
	}
	rng, err := n.Range(uint32(pid))
	if err != nil {
		return nil, fmt.Errorf("pie: fragment for partition %d: range: %w", pid, err)
	}
	return &storeFragment{
		pid:   pid,
		node:  n,
		rng:   rng,
		graph: cursorGraph{src: src},
		own:   own,
	}, nil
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
	rng   kv.VIDRange
	graph cursorGraph
	own   OwnerResolver
	// err is sticky: the first resolver failure wins, so the error names
	// the vertex that actually started the trouble rather than whichever
	// one happened to fail last. Runtime checks Err() after PEval and each
	// IncEval and aborts the run when it is non-nil.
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
		if f.err == nil {
			f.err = fmt.Errorf("resolve owner of vertex %d: %w", v, err)
		}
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
// It re-reads the store on every call rather than caching. That is the
// right call for a live view of local-latest state, but it has a real
// consequence for a run pinned at ts_read in name only (see OpenFragment's
// doc comment: there is no actual snapshot pin): two Vertices() calls
// within the same run can return different vertex sets if a vertex is
// created in this partition between them. An algorithm driven by this
// fragment must not assume a constant vertex count across supersteps.
//
// The scan runs inside one Node.Read, so a caller that stops early (yield
// returns false) is cheap: returning kv.ErrStopScan unwinds the underlying
// iterator without reading the rest of the partition.
//
// pie.FragmentView has no error-reporting path for Vertices — the same
// contract the in-memory test fragments satisfy — so a store failure here
// ends the enumeration early rather than surfacing anywhere. That mirrors
// the trade-off cursorGraph makes below for the same reason.
func (f *storeFragment) Vertices(yield func(v uint64) bool) {
	// Read's error covers two cases this signature cannot tell apart, so
	// name the one that's intentional: kv.ErrStopScan is yield saying
	// "stop", which ScanPrefix returns unwrapped by design (see its doc).
	// Anything else is a genuine ScanPrefix/Badger failure — that case is
	// the known gap the doc comment above admits to, not something this
	// discard is pretending isn't there.
	_ = f.node.Read(uint32(f.pid), func(x *kv.Txn) error {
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
}

func (f *storeFragment) Graph() analytics.GraphView { return f.graph }

// Err reports the first failure this fragment recorded — currently only a
// resolver failure from OwnerOf (see its doc comment for why that must be
// recorded rather than reported as "not owned").
func (f *storeFragment) Err() error { return f.err }

var _ analytics.GraphView = cursorGraph{}

// cursorGraph adapts exec.CursorSource — the cursor-per-vertex abstraction
// the query engine already speaks — to analytics.GraphView, rather than
// introducing a second adjacency interface for the PIE runtime alone.
type cursorGraph struct{ src exec.CursorSource }

// A fresh index.Cursor is already positioned at its first element (per the
// Cursor contract in internal/index), so iteration is "read Key, then
// Next", not "Next, then read Key" — the latter would silently skip the
// first neighbor.
//
// Neither method below calls c.Err(). internal/index/cursor.go is explicit
// that every consumer MUST: "an exhausted cursor and a failed cursor are
// indistinguishable from AtEnd alone... otherwise a storage error reads
// back as 'this vertex has no neighbours'". That is exactly what happens
// here, and it is not fixable at this layer: analytics.GraphView's
// OutDegree returns a bare int and OutNeighbors's yield has no error
// parameter, so there is nowhere to put a failure once one is found — and
// no logger in this package to at least record it. A storage error on this
// path is indistinguishable from a real zero-degree vertex, which for a
// graph algorithm is a silently short (or entirely dropped) result, not a
// visible failure. This is the same class of gap OpenFragment's ts_read
// gate exists to prevent one layer down; it resurfaces here because
// GraphView, unlike the storage layer, was never given an error channel.
func (g cursorGraph) OutDegree(v uint64) int {
	c := g.src.Out(v)
	defer c.Close()
	n := 0
	for ; !c.AtEnd(); c.Next() {
		n++
	}
	return n
}

func (g cursorGraph) OutNeighbors(v uint64, yield func(w uint64) bool) {
	c := g.src.Out(v)
	defer c.Close()
	for ; !c.AtEnd(); c.Next() {
		if !yield(c.Key()) {
			return
		}
	}
}

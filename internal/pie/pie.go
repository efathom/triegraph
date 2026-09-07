// Package pie is the PIE runtime: PEval / IncEval / Assemble over partitions
// (spec §9.1), with boundary-only message exchange (spec §8.6).
//
// It deliberately imports no transport and no internal/cluster, so the whole
// BSP loop runs in one process under test. internal/server does the wiring.
//
// Nothing outside tests constructs OpenFragment, NewGRPCExchange,
// NewPieServer, NewInProc, NewInProcBarrier, NewRuntime, or StaticPlacement
// (or calls rpc.RegisterPieServer) today, and that is expected at this
// milestone: the run driver that wires these into a live cluster -- opening
// fragments, placing partitions, driving Runtime.Run against real nodes -- is
// a later milestone (M3-3 shipped the built-in algorithms, not the driver).
// This milestone ships the runtime and proves it (against MaxID and the
// in-process/gRPC equivalence tests); it does not ship anything that runs it.
//
// The control plane is no longer pinned to one process: Runtime drives a
// Barrier rather than reading counters off live Exchange handles, so the
// coordinator and the fragments can be different processes (see barrier.go,
// and server.GRPCBarrier for the distributed implementation).
package pie

import (
	"context"

	"triegraph/internal/analytics"
)

// PartitionID names a partition; NodeID names the node serving it.
type PartitionID uint32

type NodeID uint64

// Msg is one boundary message: a value delivered to a vertex the sender does
// not own.
//
// S is the algorithm's value type. M3-1 hard-coded uint64 here, which made
// PageRank residues and SSSP weights unrepresentable; float64 would have been
// worse, because WCC and MaxID propagate vertex ids and those exceed 2^53.
type Msg[S any] struct {
	Dst    PartitionID
	Vertex uint64
	Value  S
}

// State is one fragment's partial result plus the messages it wants sent.
type State[S any] struct {
	Value map[uint64]S
	Out   []Msg[S]
}

// FragmentView is one partition's read-only view for the duration of a run.
//
// Deliberately NOT generic: it supplies graph structure and ownership, never
// values, so the storage-backed implementation in internal/server is untouched
// by the value type.
type FragmentView interface {
	Partition() PartitionID
	// Owns reports whether this partition holds v.
	Owns(v uint64) bool
	// OwnerOf names the partition holding v when it is not this one.
	//
	// It cannot return an error without that error rippling through spread,
	// Algorithm, and every fixture — none of which have an error path. A
	// resolver that fails records it on the fragment instead; see Err.
	OwnerOf(v uint64) (PartitionID, bool)
	// Vertices calls yield for each vertex this partition owns.
	Vertices(yield func(v uint64) bool)
	Graph() analytics.GraphView
	// Err reports the first failure this fragment recorded, typically an
	// owner it could not resolve. The Runtime checks it after PEval and after
	// each IncEval and aborts the run: an unresolvable owner means boundary
	// edges are being dropped, and a run that drops them returns a
	// partition-local answer that looks like a clean fixpoint.
	Err() error
}

// Algorithm is the PIE interface (spec §9.1), generic in the value type S and
// in A, the per-superstep global aggregate.
//
// A exists because some algorithms need information no single fragment has.
// PageRank needs the total vertex count for its (1-d)/N base and a global
// convergence delta; a fragment sees only its own partition. The runtime folds
// every fragment's local A at the barrier it already has — the point where all
// fragments have reported — and hands the result to the next superstep's
// IncEval. Algorithms with no global state use A = struct{}.
//
// Warning for implementers: do not use S's zero value to mean "absent" —
// for example, treating a missing map[uint64]S entry (which reads back as
// the zero value) as "no value yet". MaxID does exactly this
// (map[uint64]uint64, `if val > boundary[key]`) and it is safe there only
// because 0 is the true floor of a monotone max over unsigned vertex ids: no
// real value can be mistaken for "absent". An algorithm whose zero value is
// legitimate data — an SSSP distance of 0 at the source, for instance — would
// have that value silently dropped by the same pattern. Use an explicit
// presence check (the map's "ok" form, or a separate seen-set) instead.
type Algorithm[S, A any] interface {
	PEval(ctx context.Context, frag FragmentView) (State[S], A)
	IncEval(ctx context.Context, frag FragmentView, st State[S], msgs []Msg[S], global A) (State[S], A, bool)
	// Combine folds per-fragment aggregates into the global value.
	//
	// It must be ASSOCIATIVE: the runtime folds in whatever order fragments
	// appear, so a non-associative Combine gives answers that depend on
	// partition count and iteration order.
	Combine(locals []A) A
	Assemble(partials []State[S]) map[uint64]S
}

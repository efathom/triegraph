// Package pie is the PIE runtime: PEval / IncEval / Assemble over partitions
// (spec §9.1), with boundary-only message exchange (spec §8.6).
//
// It deliberately imports no transport and no internal/cluster, so the whole
// BSP loop runs in one process under test. internal/server does the wiring.
//
// Nothing outside tests constructs OpenFragment, NewGRPCExchange,
// NewPieServer, NewInProc, NewRuntime, or StaticPlacement (or calls
// rpc.RegisterPieServer) today, and that is expected at this milestone: the
// run driver that wires these into a live cluster -- opening fragments,
// placing partitions, driving Runtime.Run against real nodes -- is M3-3.
// This milestone ships the runtime and proves it (against MaxID and the
// in-process/gRPC equivalence test); it does not ship anything that runs it.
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
// Value is uint64, narrower than spec §9.1's Assemble(partials []S) any: see
// State's doc comment for why, and what changes when that narrowing is lifted.
type Msg struct {
	Dst    PartitionID
	Vertex uint64
	Value  uint64
}

// FragmentView is one partition's read-only view for the duration of a run
// (spec §9.1). Graph() is the local adjacency half, already modelled by
// analytics.GraphView.
type FragmentView interface {
	Partition() PartitionID
	// Owns reports whether this partition holds v.
	Owns(v uint64) bool
	// OwnerOf names the partition holding v when it is not this one.
	OwnerOf(v uint64) (PartitionID, bool)
	// Vertices calls yield for each vertex this partition owns.
	Vertices(yield func(v uint64) bool)
	Graph() analytics.GraphView
}

// State is one fragment's partial result plus the messages it wants sent.
//
// Value is map[uint64]uint64, narrower than spec §9.1's generic
// PieAlgorithm[S any] with Assemble(partials []S) any. MaxID (the only
// algorithm this milestone ships) needs nothing wider: ids and their
// propagated max are both uint64. M3-3's algorithms will not fit this --
// PageRank's residues and SSSP's edge weights are floating-point, not
// uint64 -- so generalising State.Value (and Msg.Value, and the matching
// PieMsg.value field in proto/pie.proto) to something like a type
// parameter or a oneof is M3-3's problem to solve, not this milestone's.
// Narrowing to uint64 here was a deliberate scope cut to ship the runtime
// and prove it against MaxID's closed-form answer, not an oversight.
type State struct {
	Value map[uint64]uint64
	Out   []Msg
}

// Algorithm is the PIE interface (spec §9.1).
//
// PEval runs once against local data. IncEval runs each superstep against the
// messages that arrived, and reports whether this fragment has converged.
// Assemble merges every fragment's final state at the coordinator.
type Algorithm interface {
	PEval(ctx context.Context, frag FragmentView) State
	IncEval(ctx context.Context, frag FragmentView, st State, msgs []Msg) (State, bool)
	Assemble(partials []State) map[uint64]uint64
}

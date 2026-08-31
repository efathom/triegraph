// Package pie is the PIE runtime: PEval / IncEval / Assemble over partitions
// (spec §9.1), with boundary-only message exchange (spec §8.6).
//
// It deliberately imports no transport and no internal/cluster, so the whole
// BSP loop runs in one process under test. internal/server does the wiring.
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

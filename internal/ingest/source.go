// Package ingest loads a graph into a multi-partition cluster.
//
// Two passes. The first streams the edges and computes a vertex->partition
// placement with hdrf.Placer, writing nothing; the second allocates vertex
// ids inside each partition's range and writes rows through the target.
//
// Two passes rather than one because a bulk source declares its vertices
// before its edges, so a placement decided on first sight of a vertex has no
// locality signal at all. A live feed cannot do this and needs a different
// design.
package ingest

import (
	"context"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// ExtID identifies a vertex in the SOURCE's namespace, before this system
// has assigned it an id of its own.
type ExtID struct {
	Label uint16
	ID    uint64
}

// Vertex is one row of a source's vertex stream.
type Vertex struct {
	Key    ExtID
	Labels []uint16
	Props  map[uint16]exec.Value
}

// Edge is one row of a source's edge stream, in source ids.
type Edge struct {
	From ExtID
	To   ExtID
	Type uint16
}

// Source is a graph that can be streamed twice.
//
// Twice is a real requirement: Edges is called once to plan placement and
// once to write. A source backed by a network stream cannot satisfy this;
// one backed by files can, which is what a bulk load is.
//
// Its label, edge-type and property ids are raw catalog ids, and every one
// must have been Ensure'd (catalog.Mutable) ON THE NODE THAT WRITES THE
// LOAD, before the load. In a cluster that is what puts each id's name in
// the same replicated batch as the first row using it (cluster.Node.Write
// carries the names this node has learned); an id the writing node never
// ensured reaches the replicas as a row nobody there can name.
type Source interface {
	Vertices(fn func(Vertex) error) error
	Edges(fn func(Edge) error) error
}

// Target is the cluster being written to.
//
// An interface rather than *cluster.Node so the ingester is testable
// against in-memory partitions: what is under test is placement and range
// discipline, neither of which involves Raft.
type Target interface {
	// Partitions lists the partitions to load into, ascending.
	Partitions() []uint32
	// Range reports the vertex-id range a partition owns.
	Range(pid uint32) (kv.VIDRange, error)
	// Write runs one batch against one partition.
	Write(ctx context.Context, pid uint32, fn func(*kv.Txn) error) error
}

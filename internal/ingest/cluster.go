package ingest

import (
	"context"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
)

// clusterTarget writes through a cluster.Node's Raft groups.
//
// Every write is replicated, so a load is durable as it goes rather than at
// the end — there is no bulk-import path that bypasses Raft, and adding one
// would need its own consistency story.
type clusterTarget struct{ n *cluster.Node }

// NewClusterTarget writes a load into the partitions n hosts.
func NewClusterTarget(n *cluster.Node) Target { return clusterTarget{n: n} }

func (c clusterTarget) Partitions() []uint32 { return c.n.Partitions() }

func (c clusterTarget) Range(pid uint32) (kv.VIDRange, error) { return c.n.Range(pid) }

func (c clusterTarget) Write(ctx context.Context, pid uint32, fn func(*kv.Txn) error) error {
	return c.n.Write(ctx, pid, fn)
}

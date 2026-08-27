package cluster

import (
	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

var _ rpc.LocalStore = (*Node)(nil)

// AdjCursor opens an adjacency cursor over this node's data store.
//
// It does NOT check that this node leads the partition. A read served by a
// follower is a read at that follower's applied index, which is exactly the
// consistency this milestone offers. Requiring leadership would make every
// expansion depend on an election that has nothing to do with reading.
//
// It DOES check that this node hosts the partition at all. Reading a
// partition we do not have returns no rows, and "no rows" is a valid
// expansion — so without this check a misrouted request is invisible.
func (n *Node) AdjCursor(ts uint64, pid uint32, vid uint64, etype uint16, out bool) (index.Cursor, error) {
	if !n.Hosts(pid) {
		return nil, ErrNotHosted
	}
	if out {
		return n.data.NewAdjCursor(ts, pid, vid, etype)
	}
	return n.data.NewAdjInCursor(ts, pid, vid, etype)
}

// LabelVertices lists a label's vertices in one partition, for a remote
// anchor scan.
func (n *Node) LabelVertices(pid uint32, label uint16) ([]uint64, error) {
	if !n.Hosts(pid) {
		return nil, ErrNotHosted
	}
	var out []uint64
	err := n.Read(pid, func(x *kv.Txn) error {
		vids, err := x.LabelVertices(pid, label)
		out = vids
		return err
	})
	return out, err
}

// Store exposes the data store for read-only use by the query engine.
func (n *Node) Store() *kv.Store { return n.data }

// Peers exposes the connection registry so the query engine can reach other
// nodes over the connection this node already has open to each of them.
//
// The registry, not PD's store addresses. PD records a store's address for
// operators to look at, and nothing keeps it in step with the address the
// cluster actually dials. Turning a node id into a connection is the
// registry's job, and it already holds one open per peer.
func (n *Node) Peers() *rpc.Registry { return n.reg }

// ID reports this node's identity.
func (n *Node) ID() uint64 { return n.cfg.NodeID }

// Hosts reports whether this node runs a group for pid. It consults the
// LIVE group map, not the static config: a partition created by a split is
// hosted the moment its group starts, and the config never mentions it.
func (n *Node) Hosts(pid uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, ok := n.groups[pid]
	return ok
}

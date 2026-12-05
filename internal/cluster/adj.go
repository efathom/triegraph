package cluster

import (
	"errors"

	"triegraph/internal/index"
	"triegraph/internal/kv"
	"triegraph/internal/plan"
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
func (n *Node) LabelVertices(readTs uint64, pid uint32, label uint16) ([]uint64, error) {
	if !n.Hosts(pid) {
		return nil, ErrNotHosted
	}
	var out []uint64
	err := n.readAt(readTs, pid, func(x *kv.Txn) error {
		vids, err := x.LabelVertices(pid, label)
		out = vids
		return err
	})
	return out, err
}

// VertexExists reports whether this node holds the vertex's stub.
//
// The stub (tag 0x04) is the only row that says a vertex belongs to a
// partition at all. A vertex with no properties and none of the tested
// labels is otherwise indistinguishable from one that was never here.
func (n *Node) VertexExists(ts uint64, pid uint32, vid uint64) (bool, error) {
	if !n.Hosts(pid) {
		return false, ErrNotHosted
	}
	var found bool
	err := n.readAt(ts, pid, func(x *kv.Txn) error {
		ok, err := x.VertexExists(pid, vid)
		found = ok
		return err
	})
	return found, err
}

// VertexProp returns a property's stored bytes, still in exec.EncodeValue's
// encoding. ok is false when the property is unset.
func (n *Node) VertexProp(ts uint64, pid uint32, vid uint64, prop uint16) ([]byte, bool, error) {
	if !n.Hosts(pid) {
		return nil, false, ErrNotHosted
	}
	var (
		out []byte
		ok  bool
	)
	err := n.readAt(ts, pid, func(x *kv.Txn) error {
		b, err := x.Get(kv.VertexPropKey(pid, vid, prop))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		// Copied: Badger reuses the buffer a Get hands back, and this
		// outlives the transaction it came from.
		out = append([]byte(nil), b...)
		ok = true
		return nil
	})
	return out, ok, err
}

// VertexHasLabel is a point lookup in the label index (tag 0x05).
func (n *Node) VertexHasLabel(ts uint64, pid uint32, vid uint64, label uint16) (bool, error) {
	if !n.Hosts(pid) {
		return false, ErrNotHosted
	}
	var has bool
	err := n.readAt(ts, pid, func(x *kv.Txn) error {
		_, err := x.Get(kv.LabelIndexKey(pid, label, vid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		has = true
		return nil
	})
	return has, err
}

// RowGet reads one raw row of pid as of ts (zero: latest). A write
// transaction on a node that does not host pid reads through it.
func (n *Node) RowGet(ts uint64, pid uint32, key []byte) ([]byte, bool, error) {
	if !n.Hosts(pid) {
		return nil, false, ErrNotHosted
	}
	var (
		out []byte
		ok  bool
	)
	err := n.readAt(ts, pid, func(x *kv.Txn) error {
		b, err := x.Get(key)
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		out, ok = append([]byte(nil), b...), true
		return nil
	})
	return out, ok, err
}

// RowScan calls fn with every raw row of pid under prefix as of ts (zero:
// latest), in key order, from the first key at or after seek (nil: the
// prefix's start).
func (n *Node) RowScan(ts uint64, pid uint32, prefix, seek []byte, fn func(k, v []byte) error) error {
	if !n.Hosts(pid) {
		return ErrNotHosted
	}
	return n.readAt(ts, pid, func(x *kv.Txn) error { return x.ScanFrom(prefix, seek, fn) })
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

// DataDir is the data store's directory, for state that lives beside it
// (feature group files).
func (n *Node) DataDir() string { return n.cfg.DataDir }

// Hosts reports whether this node runs a group for pid. It consults the
// LIVE group map, not the static config: a partition created by a split is
// hosted the moment its group starts, and the config never mentions it.
func (n *Node) Hosts(pid uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	_, ok := n.groups[pid]
	return ok
}

// PartitionCounters reads one partition's cardinality counters for a remote
// cost model.
//
// Hosted-check first, like every other read here. A partition this node does
// not hold has no counters, and answering with zeros would tell the planner
// it had found an empty partition rather than that it had asked the wrong
// node — and an "empty" partition looks like the cheapest thing in the
// cluster to anchor on.
func (n *Node) PartitionCounters(pid uint32) (labels, etypes, outSrc, inSrc map[uint16]uint64,
	vertices uint64, err error) {
	if !n.Hosts(pid) {
		return nil, nil, nil, nil, 0, ErrNotHosted
	}
	var c plan.Counters
	if err := n.Read(pid, func(x *kv.Txn) error {
		var rerr error
		c, rerr = plan.ReadCounters(x, pid)
		return rerr
	}); err != nil {
		return nil, nil, nil, nil, 0, err
	}
	return c.Labels, c.ETypes, c.OutSrc, c.InSrc, c.Vertices, nil
}

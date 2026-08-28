package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// ErrNotHosted is returned for a partition this node is not a voter in.
var ErrNotHosted = errors.New("cluster: partition is not hosted on this node")

// Node is one process in the cluster.
type Node struct {
	cfg   Config
	raft  *raftdb.DB
	data  *kv.Store
	reg   *rpc.Registry
	tr    *rpc.Transport
	gsrv  *grpc.Server
	lis   net.Listener
	gcOff chan struct{}

	mu     sync.RWMutex
	groups map[uint32]*raftx.Group
	// writeMu serialises Simulate+propose per partition.
	//
	// Simulate runs a closure against the CURRENT store state and returns
	// its effects; ProposeWait then replicates them. Between those two
	// steps another write can apply, so a closure that READS before it
	// writes — a uniqueness check, a Percolator prewrite — can pass its
	// check against state that is stale by the time its own entry applies.
	// Six concurrent writers all saw "no conflict" and all committed the
	// same key.
	//
	// The cost is one in-flight write per partition. That is the honest
	// price of making read-then-write closures sound; TiKV pays it as
	// per-key latches, which is finer-grained and much more machinery.
	writeMu map[uint32]*sync.Mutex

	closeOnce sync.Once
}

// Open brings the node up: both stores, a group per hosted partition, and
// the gRPC server.
//
// It does NOT campaign. A node that elects itself on startup would disrupt a
// running group every time an operator restarted a follower.
func Open(cfg Config) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	n := &Node{
		cfg:     cfg,
		groups:  map[uint32]*raftx.Group{},
		writeMu: map[uint32]*sync.Mutex{},
		gcOff:   make(chan struct{}),
	}

	var err error
	if n.raft, err = raftdb.Open(cfg.RaftDir); err != nil {
		return nil, err
	}
	if n.data, err = kv.Open(kv.Options{Dir: cfg.DataDir}); err != nil {
		_ = n.raft.Close()
		return nil, err
	}
	if n.reg, err = rpc.NewRegistry(cfg.NodeID, cfg.Peers); err != nil {
		_ = n.Close()
		return nil, err
	}
	n.tr = rpc.NewTransport(n.reg, rpc.TransportOptions{})

	// The listener comes up before the groups: a peer may Step a message at
	// us the instant our first outbound heartbeat lands.
	if cfg.Listener != nil {
		n.lis = cfg.Listener
	} else if n.lis, err = net.Listen("tcp", cfg.Addr); err != nil {
		_ = n.Close()
		return nil, fmt.Errorf("cluster: listen on %s: %w", cfg.Addr, err)
	}
	n.gsrv = grpc.NewServer(rpc.ServerOptions()...)
	rpc.RegisterRaftTransportServer(n.gsrv, rpc.NewServer(n))
	rpc.RegisterExpansionServer(n.gsrv, rpc.NewExpansionService(n))
	go func() { _ = n.gsrv.Serve(n.lis) }()

	for pid, p := range cfg.Partitions {
		if !cfg.Hosts(pid) {
			continue
		}
		if err := n.startGroup(pid, p); err != nil {
			_ = n.Close()
			return nil, err
		}
	}

	// Partitions created by a split are not in the static config; their
	// range record is the evidence they exist.
	discovered, err := n.discoverPartitions()
	if err != nil {
		_ = n.Close()
		return nil, err
	}
	for pid, voters := range discovered {
		if _, ok := cfg.Partitions[pid]; ok {
			continue
		}
		if err := n.startGroup(pid, Partition{Voters: voters}); err != nil {
			_ = n.Close()
			return nil, err
		}
	}

	go n.raft.RunGC(n.gcOff, raftdb.GCConfig{Interval: cfg.GCInterval, ValueLogGC: true})
	return n, nil
}

func (n *Node) startGroup(pid uint32, p Partition) error {
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		return err
	}
	peers := make([]raft.Peer, 0, len(p.Voters))
	for _, v := range p.Voters {
		peers = append(peers, raft.Peer{ID: v})
	}
	// The applied index comes from kvdb, not from the Raft store: see
	// readAppliedIndex. raftdb's copy can be ahead after a crash.
	applied, err := n.readAppliedIndex(pid)
	if err != nil {
		return err
	}
	g, err := raftx.StartGroup(raftx.GroupConfig{
		PartitionID: uint64(pid),
		Self:        n.cfg.NodeID,
		Peers:       peers,
		Storage:     st,
		Applied:     applied,
		Apply:       func(i uint64, b []byte) error { return n.apply(pid, i, b) },
		Transport:   n.tr.ForGroup(uint64(pid)),
		TickMS:      n.cfg.TickMS,
		// Snapshotting is what makes the GC loop's truncation survivable:
		// without it, a follower that falls behind the retained window can
		// never be caught up.
		Snapshot:        func() (uint64, []byte, error) { return n.GenerateSnapshot(pid) },
		Install:         func(i uint64, b []byte) error { return n.InstallSnapshot(pid, i, b) },
		SnapshotEntries: n.cfg.SnapshotEntries,
	})
	if err != nil {
		return fmt.Errorf("cluster: start partition %d: %w", pid, err)
	}
	n.mu.Lock()
	n.groups[pid] = g
	if _, ok := n.writeMu[pid]; !ok {
		n.writeMu[pid] = &sync.Mutex{}
	}
	n.mu.Unlock()
	return nil
}

// writeLock returns the per-partition write latch.
func (n *Node) writeLock(pid uint32) *sync.Mutex {
	n.mu.Lock()
	defer n.mu.Unlock()
	m, ok := n.writeMu[pid]
	if !ok {
		m = &sync.Mutex{}
		n.writeMu[pid] = m
	}
	return m
}

func (n *Node) group(pid uint32) (*raftx.Group, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	g, ok := n.groups[pid]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrNotHosted, pid)
	}
	return g, nil
}

// Write runs fn once, replicates its effects, and returns when this node has
// applied them.
//
// fn runs on THIS node only, against a transaction that is discarded without
// committing. What crosses the wire is the list of key/value ops it produced
// — see kv.Simulate. Running fn on every replica instead would have each of
// them allocate their own vertex ids and diverge on the first CREATE.
func (n *Node) Write(ctx context.Context, pid uint32, fn func(*kv.Txn) error) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	// Held across Simulate AND the propose. A closure that reads before it
	// writes is only sound if nothing applies in between — see writeMu.
	lk := n.writeLock(pid)
	lk.Lock()
	defer lk.Unlock()

	ops, err := n.data.Simulate(fn)
	if err != nil {
		return err // the closure failed; nothing is proposed
	}
	if len(ops) == 0 {
		return nil // a read-only closure has nothing to replicate
	}
	// Refuse a stale-routed write before it is proposed. Once a partition's
	// range narrows, a client that routed on the old directory would
	// otherwise write a vertex into a partition that no longer owns it —
	// invisible to every reader that routed correctly.
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	if err := checkRange(pid, r, ops); err != nil {
		return err
	}
	b, err := encodeBatch(pid, ops)
	if err != nil {
		return err
	}
	return g.ProposeWait(ctx, b)
}

// Read runs fn against the local data store at the latest local state.
//
// This is a LOCAL read: it reflects everything this node has applied, which
// on a follower may lag the leader. Linearizable reads need the ReadIndex
// barrier plus a wait for applied >= index, which is spec §7.4 and plan 3.
func (n *Node) Read(pid uint32, fn func(*kv.Txn) error) error {
	if _, err := n.group(pid); err != nil {
		return err
	}
	return n.data.ViewAt(0, fn)
}

// Deliver routes an inbound raft message to its group (rpc.Router).
func (n *Node) Deliver(group uint64, m *raftpb.Message) error {
	g, err := n.group(uint32(group))
	if err != nil {
		return err
	}
	return g.Step(m)
}

// Campaign asks a partition to elect this node. Single-voter groups need it
// once after bootstrap; multi-voter groups elect on their own.
func (n *Node) Campaign(pid uint32) error {
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	return g.Campaign()
}

// LeaderID reports a partition's known leader, 0 when unknown.
func (n *Node) LeaderID(pid uint32) uint64 {
	g, err := n.group(pid)
	if err != nil {
		return 0
	}
	return g.LeaderID()
}

// FirstIndex reports the first Raft index still retained for a partition.
// It rises above 1 only after compaction, so it is how a test tells a
// snapshot catch-up from an ordinary one.
func (n *Node) FirstIndex(pid uint32) (uint64, error) {
	if _, err := n.group(pid); err != nil {
		return 0, err
	}
	st, err := n.raft.Storage(uint64(pid))
	if err != nil {
		return 0, err
	}
	return st.FirstIndex()
}

// AppliedIndex reports how far this node's DATA has been applied for a
// partition, read from kvdb rather than from the Raft store.
func (n *Node) AppliedIndex(pid uint32) (uint64, error) {
	if _, err := n.group(pid); err != nil {
		return 0, err
	}
	return n.readAppliedIndex(pid)
}

// Close shuts the node down in reverse dependency order: stop accepting, stop
// proposing, then close the stores. Idempotent.
func (n *Node) Close() error {
	var first error
	n.closeOnce.Do(func() {
		close(n.gcOff)
		if n.gsrv != nil {
			// Stop, NOT GracefulStop. GracefulStop blocks until every open
			// RPC returns, and the raft Stream is long-lived by design — it
			// ends when the PEER closes it, which a shutting-down node
			// cannot make happen. GracefulStop here deadlocks forever.
			n.gsrv.Stop() // also closes n.lis
		}
		n.mu.Lock()
		groups := make([]*raftx.Group, 0, len(n.groups))
		for _, g := range n.groups {
			groups = append(groups, g)
		}
		n.groups = map[uint32]*raftx.Group{}
		n.mu.Unlock()
		for _, g := range groups {
			g.Stop()
		}
		if n.tr != nil {
			n.tr.Close()
		}
		for _, c := range []func() error{
			func() error {
				if n.reg == nil {
					return nil
				}
				return n.reg.Close()
			},
			func() error {
				if n.data == nil {
					return nil
				}
				return n.data.Close()
			},
			func() error {
				if n.raft == nil {
					return nil
				}
				return n.raft.Close()
			},
		} {
			if err := c(); err != nil && first == nil {
				first = err
			}
		}
	})
	return first
}

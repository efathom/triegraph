package rpc

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	ErrUnknownPeer = errors.New("rpc: unknown peer")
	ErrSelf        = errors.New("rpc: refusing to dial self")
	ErrClosed      = errors.New("rpc: registry is closed")
)

// Peer is one other node and the connection to it.
type Peer struct {
	ID   uint64
	Addr string

	conn      *grpc.ClientConn
	client    RaftTransportClient
	expansion ExpansionClient
	pie       PieClient
	txnSteps  TxnStepsClient
	sampling  SamplingClient
	snapshots SnapshotTransferClient
}

// Client returns the raft transport stub for this peer.
func (p *Peer) Client() RaftTransportClient { return p.client }

// Expansion returns the query-expansion stub for this peer. It shares the
// peer's single ClientConn: a second connection to the same node would
// double the HTTP/2 sessions for no benefit, and gRPC already multiplexes
// concurrent streams over one.
func (p *Peer) Expansion() ExpansionClient { return p.expansion }

// Pie returns the PIE stub for this peer: boundary messages, barrier reports
// and the run lifecycle. It shares the peer's single ClientConn for the same
// reason Expansion does — a second connection to the same node would double
// the HTTP/2 sessions for no benefit.
func (p *Peer) Pie() PieClient { return p.pie }

// TxnSteps returns the transactional-step stub for this peer: a coordinator
// on a node that does not host a partition asks a holder to apply the step
// through its group. Shares the peer's single ClientConn like the others.
func (p *Peer) TxnSteps() TxnStepsClient { return p.txnSteps }

// Sampling returns the sampling stub for this peer: one hop over a partition
// this node does not hold, asked of the node that does. Shares the peer's
// single ClientConn like the others.
func (p *Peer) Sampling() SamplingClient { return p.sampling }

// Snapshots returns the copy-transfer stub for this peer. It shares the
// peer's single ClientConn like the others.
func (p *Peer) Snapshots() SnapshotTransferClient { return p.snapshots }

// Registry maps node ids to addresses and owns one gRPC connection per peer.
//
// Topology is static in plan 1: it comes from a config file and never
// changes at runtime. Plan 2's placement driver replaces this wholesale, so
// there is deliberately no Add/Remove here — a half-dynamic registry would
// be harder to delete than a fixed one.
type Registry struct {
	self  uint64
	addrs map[uint64]string
	extra []grpc.DialOption

	mu     sync.Mutex
	peers  map[uint64]*Peer
	closed bool
}

// NewRegistry builds a registry from a static topology. It does not connect:
// grpc.NewClient is lazy, so a node starts even when every peer is down.
//
// extra adds dial options, for a test that needs to see transport behaviour
// the defaults would take hours to reach (a tiny flow-control window, say).
func NewRegistry(self uint64, addrs map[uint64]string, extra ...grpc.DialOption) (*Registry, error) {
	if self == 0 {
		return nil, errors.New("rpc: node id 0 is not a valid identity")
	}
	if _, ok := addrs[self]; !ok {
		return nil, fmt.Errorf("rpc: topology has no address for this node (%d)", self)
	}
	cp := make(map[uint64]string, len(addrs))
	for id, a := range addrs {
		if id == 0 {
			return nil, errors.New("rpc: node id 0 is not a valid identity")
		}
		if a == "" {
			return nil, fmt.Errorf("rpc: node %d has an empty address", id)
		}
		cp[id] = a
	}
	return &Registry{self: self, addrs: cp, peers: map[uint64]*Peer{}, extra: extra}, nil
}

func (r *Registry) Self() uint64 { return r.self }

// IDs lists every peer except this node, in ascending order so a caller's
// startup is deterministic.
func (r *Registry) IDs() []uint64 {
	out := make([]uint64, 0, len(r.addrs))
	for id := range r.addrs {
		if id != r.self {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Peer returns the connection to a node, dialling on first use.
//
// The ClientConn is created once and reused. gRPC reconnects it on its own
// with exponential backoff, so there is no retry loop here — adding one
// would fight the one inside the library.
func (r *Registry) Peer(id uint64) (*Peer, error) {
	if id == r.self {
		return nil, fmt.Errorf("%w (%d)", ErrSelf, id)
	}
	addr, ok := r.addrs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrUnknownPeer, id)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if p, ok := r.peers[id]; ok {
		return p, nil
	}

	opts := append([]grpc.DialOption{
		// Plan 1 is single-tenant on a trusted network; mTLS is spec §11.3
		// and lands with the placement driver in plan 2, which is where
		// certificate distribution has an owner.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, DialOptions()...)
	opts = append(opts, r.extra...)

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("rpc: connect to node %d at %s: %w", id, addr, err)
	}
	p := &Peer{ID: id, Addr: addr, conn: conn,
		client:    NewRaftTransportClient(conn),
		expansion: NewExpansionClient(conn),
		pie:       NewPieClient(conn),
		txnSteps:  NewTxnStepsClient(conn),
		sampling:  NewSamplingClient(conn),
		snapshots: NewSnapshotTransferClient(conn),
	}
	r.peers[id] = p
	return p, nil
}

// Close shuts every connection down. Idempotent, and it reports the first
// failure rather than the last so the earliest cause survives.
func (r *Registry) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var first error
	for _, p := range r.peers {
		if err := p.conn.Close(); err != nil && first == nil {
			first = err
		}
	}
	r.peers = map[uint64]*Peer{}
	return first
}

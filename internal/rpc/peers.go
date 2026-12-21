package rpc

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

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

// ResolveTimeout bounds one lookup of an address the configuration does
// not hold, made inline by a caller off a raft loop.
const ResolveTimeout = 2 * time.Second

// A PD-found peer whose dial failed is not dialled again for a while:
// redialBase after the first failure, doubling to redialCap, reset by a
// dial that works. A configured peer is left to gRPC's own backoff.
const (
	redialBase = 100 * time.Millisecond
	redialCap  = 5 * time.Second
)

// redial is one id's backoff: the delay its next failure starts from, and
// when it may next be dialled.
type redial struct {
	delay time.Duration
	until time.Time
}

// Resolver finds the address of a node the configuration does not name:
// PD's directory, in a node linked to PD. ok false means the node is
// unknown, or must not be dialled (a retired store).
type Resolver func(ctx context.Context, id uint64) (addr string, ok bool)

// Registry maps node ids to addresses and owns one gRPC connection per peer.
//
// Addresses come from two places. The seed is the configuration's, fixed
// for the registry's life, and always wins: a test harness that points a
// peer at a proxy must not have PD's real address put in its place. Any
// other id is looked up through the resolver (SetResolver) and the answer
// kept until Forget, or a failed dial, drops it.
type Registry struct {
	self  uint64
	seed  map[uint64]string
	extra []grpc.DialOption

	mu     sync.Mutex
	peers  map[uint64]*Peer
	closed bool
	// resolve is nil until SetResolver; resolved holds its answers, and
	// resolving the ids a background lookup is out for (ResolveAsync).
	resolve   Resolver
	resolved  map[uint64]string
	resolving map[uint64]bool
	// backoff holds the PD-found ids whose last dial failed. See redial.
	backoff map[uint64]*redial
	// onRetire is told of each id Retire drops: see Transport.retire.
	onRetire []func(uint64)
}

// NewRegistry builds a registry from a static topology. It does not connect:
// grpc.NewClient is lazy, so a node starts even when every peer is down.
//
// extra adds dial options, for a test that needs to see transport behaviour
// the defaults would take hours to reach (a tiny flow-control window, say).
func NewRegistry(self uint64, seed map[uint64]string, extra ...grpc.DialOption) (*Registry, error) {
	if self == 0 {
		return nil, errors.New("rpc: node id 0 is not a valid identity")
	}
	if _, ok := seed[self]; !ok {
		return nil, fmt.Errorf("rpc: topology has no address for this node (%d)", self)
	}
	cp := make(map[uint64]string, len(seed))
	for id, a := range seed {
		if id == 0 {
			return nil, errors.New("rpc: node id 0 is not a valid identity")
		}
		if a == "" {
			return nil, fmt.Errorf("rpc: node %d has an empty address", id)
		}
		cp[id] = a
	}
	return &Registry{self: self, seed: cp, peers: map[uint64]*Peer{}, extra: extra,
		resolved: map[uint64]string{}, resolving: map[uint64]bool{},
		backoff: map[uint64]*redial{}}, nil
}

func (r *Registry) Self() uint64 { return r.self }

// SetResolver installs where an id the seed does not hold is looked up.
// Neither self nor a seed id is ever looked up.
func (r *Registry) SetResolver(fn func(ctx context.Context, id uint64) (addr string, ok bool)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resolve = fn
}

// IDs lists every peer except this node -- the seed's and those resolved
// so far -- in ascending order so a caller's startup is deterministic.
func (r *Registry) IDs() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint64, 0, len(r.seed)+len(r.resolved))
	for id := range r.seed {
		if id != r.self {
			out = append(out, id)
		}
	}
	for id := range r.resolved {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Known reports, without looking anything up, whether id has an address:
// a seed id, or one resolved and not since forgotten. Never true for self.
func (r *Registry) Known(id uint64) bool {
	if id == r.self {
		return false
	}
	if _, ok := r.seed[id]; ok {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.resolved[id]
	return ok
}

// ResolveAsync starts a background lookup of id unless it needs none (self,
// a known id, no resolver) or one is already out. It never blocks: it is
// for a caller on a raft loop, which drops the message it could not place
// and lets raft resend it once the lookup has landed.
func (r *Registry) ResolveAsync(id uint64) {
	if id == r.self || r.seedHas(id) {
		return
	}
	r.mu.Lock()
	fn := r.resolve
	_, known := r.resolved[id]
	if fn == nil || known || r.closed || r.resolving[id] || r.backingOffLocked(id) {
		r.mu.Unlock()
		return
	}
	r.resolving[id] = true
	r.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), ResolveTimeout)
		defer cancel()
		addr, ok := fn(ctx, id)
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.resolving, id)
		if ok && addr != "" && !r.closed {
			r.resolved[id] = addr
		}
	}()
}

func (r *Registry) seedHas(id uint64) bool {
	_, ok := r.seed[id]
	return ok
}

// Forget drops what was resolved for id, and its connection, so the next
// Peer looks it up again: the node may have moved, or retired. A seed id
// keeps its address and connection -- the configuration is not a cache.
func (r *Registry) Forget(id uint64) {
	if r.seedHas(id) {
		return
	}
	r.mu.Lock()
	p := r.forgetLocked(id)
	r.mu.Unlock()
	closePeer(p)
}

// forgetLocked drops id's resolved address and takes its connection out,
// for the caller to close once r.mu is released: closing a ClientConn
// waits on its goroutines, and no lock should be held across that.
func (r *Registry) forgetLocked(id uint64) *Peer {
	delete(r.resolved, id)
	p, ok := r.peers[id]
	if !ok {
		return nil
	}
	delete(r.peers, id)
	return p
}

func closePeer(p *Peer) {
	if p != nil {
		_ = p.conn.Close()
	}
}

// Retire forgets id because PD has retired it or no longer knows it, and
// tells every transport over this registry (onRetire), so its sender for
// id stops instead of idling for the life of the node. A configured id is
// left alone.
func (r *Registry) Retire(id uint64) {
	if id == r.self || r.seedHas(id) {
		return
	}
	r.mu.Lock()
	p := r.forgetLocked(id)
	hooks := append([]func(uint64){}, r.onRetire...)
	r.mu.Unlock()
	closePeer(p)
	for _, fn := range hooks {
		fn(id)
	}
}

// addRetireHook registers fn to be called with each id Retire drops.
func (r *Registry) addRetireHook(fn func(uint64)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onRetire = append(r.onRetire, fn)
}

// DialFailed records that a connection to id could not be made: a
// PD-found id is forgotten (Forget) and backed off, so it is neither looked
// up nor dialled again until the backoff passes. A configured id is left
// alone.
func (r *Registry) DialFailed(id uint64) {
	if id == r.self || r.seedHas(id) {
		return
	}
	r.mu.Lock()
	p := r.forgetLocked(id)
	r.failedLocked(id)
	r.mu.Unlock()
	closePeer(p)
}

// lookupFailed backs off a PD-found id that Peer could not resolve, unless
// it is backing off already (Peer refused it for that, and the delay must
// not double for it). So a sender whose peer PD does not know asks again
// on the backoff's schedule, not for every batch.
func (r *Registry) lookupFailed(id uint64) {
	if id == r.self || r.seedHas(id) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.backingOffLocked(id) {
		r.failedLocked(id)
	}
}

// DialSucceeded resets id's backoff.
func (r *Registry) DialSucceeded(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.backoff, id)
}

func (r *Registry) failedLocked(id uint64) {
	b, ok := r.backoff[id]
	if !ok {
		b = &redial{}
		r.backoff[id] = b
	}
	if b.delay == 0 {
		b.delay = redialBase
	} else {
		b.delay = min(2*b.delay, redialCap)
	}
	b.until = time.Now().Add(b.delay)
}

func (r *Registry) backingOffLocked(id uint64) bool {
	b, ok := r.backoff[id]
	return ok && time.Now().Before(b.until)
}

// Resolved lists the ids whose addresses came from the resolver, not the
// configuration, in no particular order.
func (r *Registry) Resolved() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint64, 0, len(r.resolved))
	for id := range r.resolved {
		out = append(out, id)
	}
	return out
}

// Peer returns the connection to a node, dialling on first use.
//
// An id the seed does not hold is looked up through the resolver inline,
// bounded by ResolveTimeout, so Peer must not be called on a raft loop for
// one (the transport uses Known and ResolveAsync there instead).
//
// The ClientConn is created once and reused. gRPC reconnects it on its own
// with exponential backoff, so there is no retry loop here — adding one
// would fight the one inside the library.
func (r *Registry) Peer(id uint64) (*Peer, error) {
	if id == r.self {
		return nil, fmt.Errorf("%w (%d)", ErrSelf, id)
	}
	addr, seeded := r.seed[id]

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrClosed
	}
	if p, ok := r.peers[id]; ok {
		r.mu.Unlock()
		return p, nil
	}
	if !seeded && r.backingOffLocked(id) {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: %d (backing off after a failed dial)", ErrUnknownPeer, id)
	}
	if !seeded {
		var ok bool
		if addr, ok = r.resolved[id]; !ok {
			fn := r.resolve
			r.mu.Unlock()
			if fn == nil {
				return nil, fmt.Errorf("%w: %d", ErrUnknownPeer, id)
			}
			ctx, cancel := context.WithTimeout(context.Background(), ResolveTimeout)
			addr, ok = fn(ctx, id)
			cancel()
			if !ok || addr == "" {
				return nil, fmt.Errorf("%w: %d", ErrUnknownPeer, id)
			}
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				return nil, ErrClosed
			}
			// A failed dial meanwhile backed the id off: the address just
			// looked up may be the one that failed.
			if r.backingOffLocked(id) {
				r.mu.Unlock()
				return nil, fmt.Errorf("%w: %d (backing off after a failed dial)", ErrUnknownPeer, id)
			}
			if p, ok := r.peers[id]; ok { // dialled meanwhile
				r.mu.Unlock()
				return p, nil
			}
			r.resolved[id] = addr
		}
	}
	defer r.mu.Unlock()

	opts := append([]grpc.DialOption{
		// Plan 1 is single-tenant on a trusted network; mTLS is spec §11.3
		// and lands with the placement driver in plan 2, which is where
		// certificate distribution has an owner.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, DialOptions()...)
	opts = append(opts, r.extra...)

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		// A resolved address that cannot be dialled is looked up afresh,
		// once the backoff allows.
		if !seeded {
			delete(r.resolved, id)
			r.failedLocked(id)
		}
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

// backoffDelay is id's current backoff delay, 0 for none. A test seam.
func (r *Registry) backoffDelay(id uint64) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok := r.backoff[id]; ok {
		return b.delay
	}
	return 0
}

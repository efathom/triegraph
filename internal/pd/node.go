package pd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"

	"triegraph/internal/raftdb"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// PDGroup is the reserved Raft group id for PD. Data partitions start at 1.
const PDGroup = 0

// ErrNotLeader means this PD is not the one that may serve.
var ErrNotLeader = errors.New("pd: not the leader")

// Config is the PD cluster's static topology. Unlike a store's, PD's own
// membership genuinely is static — it is the thing that would otherwise
// tell it what membership to have.
type Config struct {
	NodeID  uint64
	Addr    string
	Peers   map[uint64]string
	RaftDir string
	TickMS  int
	// SaveInterval is how far ahead the TSO watermark is persisted. Larger
	// means fewer Raft writes and a longer wait after failover before
	// timestamps resume. 0 means 3s (spec §7.2).
	SaveInterval time.Duration
	Timeouts     Timeouts
	// Sizing is the split/merge policy. Zero values take the spec's
	// thresholds with both policies on.
	Sizing SizingConfig
	// StoreRetireAfter is how long a store stays down before PD retires
	// its id for good. 0 takes 30 minutes; see SchedulerConfig.
	StoreRetireAfter time.Duration
	// AddTimeout is how long an add may go without progress before it is
	// abandoned. 0 takes 20 minutes; see SchedulerConfig.
	AddTimeout time.Duration
	// Clock is PD's clock, injectable for tests.
	Clock Clock
	// Listener, when set, is used instead of dialling Addr — the node
	// takes ownership and closes it. See cluster.Config.Listener for why
	// this exists: reserving a port and binding it later is a race against
	// every other consumer of the ephemeral range, this process's own
	// loopback dials included.
	Listener net.Listener

	// Test seams. sendFilter sees every raft message before it is sent: it
	// may change it, and returning false drops it. afterAlloc runs with
	// timestamps allocated and not yet answered.
	sendFilter func(*raftpb.Message) bool
	afterAlloc func()
}

// SizingConfig is the part of the scheduler an operator sets in the
// config file: the split and merge thresholds, and whether each policy
// runs at all.
type SizingConfig struct {
	SplitSize, MergeSize uint64
	NoSplit, NoMerge     bool
	// Replicas is the voter count the replica policy keeps every
	// partition at. 0 takes the spec's 3.
	Replicas int
	// ReplicaImbalance is how far from the mean a store's data may be
	// before PD moves replicas (SchedulerConfig.ReplicaImbalance);
	// 0 takes DefaultReplicaImbalance, so a cluster rebalances unless told
	// not to. NoRebalance switches it off. MaxMovesPerStore and MaxMoves
	// cap the moves under way; 0 takes the scheduler's 1 and 2.
	ReplicaImbalance           float64
	NoRebalance                bool
	MaxMovesPerStore, MaxMoves int
}

// scheduler is the part of a SchedulerConfig this sets.
func (c SizingConfig) scheduler() SchedulerConfig {
	imbalance := c.ReplicaImbalance
	if imbalance == 0 {
		imbalance = DefaultReplicaImbalance
	}
	if c.NoRebalance {
		imbalance = 0
	}
	return SchedulerConfig{
		Replicas:  c.Replicas,
		SplitSize: c.SplitSize, MergeSize: c.MergeSize,
		NoSplit: c.NoSplit, NoMerge: c.NoMerge,
		ReplicaImbalance: imbalance,
		MaxMovesPerStore: c.MaxMovesPerStore, MaxMoves: c.MaxMoves,
	}
}

func (c Config) validate() error {
	if c.NodeID == 0 {
		return errors.New("pd: NodeID 0 is not a valid identity")
	}
	if c.Addr == "" {
		return errors.New("pd: Addr is required")
	}
	if _, ok := c.Peers[c.NodeID]; !ok {
		return fmt.Errorf("pd: Peers has no address for this node (%d)", c.NodeID)
	}
	if c.RaftDir == "" {
		return errors.New("pd: RaftDir is required")
	}
	if c.Sizing.ReplicaImbalance < 0 || c.Sizing.MaxMovesPerStore < 0 || c.Sizing.MaxMoves < 0 {
		return errors.New("pd: replica_imbalance, max_moves_per_store and max_moves must not be negative")
	}
	return nil
}

// Node is one PD replica.
type Node struct {
	cfg   Config
	raft  *raftdb.DB
	reg   *rpc.Registry
	tr    *rpc.Transport
	g     *raftx.Group
	st    *State
	tso   *TSO
	sched *Scheduler
	lis   net.Listener
	gsrv  *grpc.Server

	mu sync.Mutex
	// tsoTerm is the raft term the oracle was last recovered for. A change
	// means leadership moved and the oracle must re-read the watermark
	// before serving anything. Only serveTso touches it.
	tsoTerm uint64
	// tsoQueue is the callers of Tso waiting for the next round, and
	// tsoRunning whether serveTso is running.
	tsoQueue   []*tsoRequest
	tsoRunning bool

	// leaderOverride is a test-only seam; 0 means "ask raft".
	leaderOverride atomic.Uint64

	closeOnce sync.Once
}

func Open(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Timeouts == (Timeouts{}) {
		cfg.Timeouts = DefaultTimeouts()
	}
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	n := &Node{cfg: cfg, st: NewState()}
	sched := cfg.Sizing.scheduler()
	sched.Timeouts, sched.StoreRetireAfter = cfg.Timeouts, cfg.StoreRetireAfter
	sched.AddTimeout = cfg.AddTimeout
	n.sched = NewScheduler(sched)

	var err error
	if n.raft, err = raftdb.Open(cfg.RaftDir); err != nil {
		return nil, err
	}
	if n.reg, err = rpc.NewRegistry(cfg.NodeID, cfg.Peers); err != nil {
		_ = n.Close()
		return nil, err
	}
	n.tr = rpc.NewTransport(n.reg, rpc.TransportOptions{})

	// The oracle persists through Raft. It costs a round trip, but only
	// once per SaveInterval — and an unpersisted watermark is the exact
	// corruption the watermark exists to prevent.
	n.tso = NewTSO(cfg.Clock, cfg.SaveInterval, n.persistWatermark)

	st, err := n.raft.Storage(PDGroup)
	if err != nil {
		_ = n.Close()
		return nil, err
	}
	peers := make([]raft.Peer, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peers = append(peers, raft.Peer{ID: id})
	}
	n.g, err = raftx.StartGroup(raftx.GroupConfig{
		PartitionID: PDGroup,
		Self:        cfg.NodeID,
		Peers:       peers,
		Storage:     st,
		Volatile:    true, // State is in memory
		// A leader that lost the lead must not have what it decided then
		// committed through the new one.
		NoProposalForwarding: true,
		Apply:                n.st.Apply,
		Transport:            n.transport(),
		TickMS:               cfg.TickMS,
		// SnapshotAt reads the payload and its index under ONE lock.
		Snapshot: n.st.SnapshotAt,
		Install:  func(_ uint64, b []byte) error { return n.st.Restore(b) },
	})
	if err != nil {
		_ = n.Close()
		return nil, err
	}

	if cfg.Listener != nil {
		n.lis = cfg.Listener
	} else if n.lis, err = net.Listen("tcp", cfg.Addr); err != nil {
		_ = n.Close()
		return nil, fmt.Errorf("pd: listen on %s: %w", cfg.Addr, err)
	}
	n.gsrv = grpc.NewServer(rpc.ServerOptions()...)
	rpc.RegisterPdServer(n.gsrv, NewServer(n))
	rpc.RegisterRaftTransportServer(n.gsrv, rpc.NewServer(n))
	// No copy files yet: a node refuses an incoming copy until it has
	// somewhere to stage one.
	rpc.RegisterSnapshotTransferServer(n.gsrv, rpc.NewSnapshotServer(n, nil, 0))
	go func() { _ = n.gsrv.Serve(n.lis) }()
	return n, nil
}

// transport is the PD group's, behind the test seam if one is set.
func (n *Node) transport() raftx.Transport {
	tr := n.tr.ForGroup(PDGroup)
	if rt, ok := tr.(raftx.ReportingTransport); ok && n.cfg.sendFilter != nil {
		return filteredTransport{ReportingTransport: rt, keep: n.cfg.sendFilter}
	}
	return tr
}

type filteredTransport struct {
	raftx.ReportingTransport
	keep func(*raftpb.Message) bool
}

func (f filteredTransport) Send(msgs []*raftpb.Message) {
	f.ReportingTransport.Send(slices.DeleteFunc(slices.Clone(msgs),
		func(m *raftpb.Message) bool { return !f.keep(m) }))
}

// State exposes the state machine for reads.
func (n *Node) State() *State { return n.st }

// Group exposes the Raft group, for the server's leader checks and tests.
func (n *Node) Group() *raftx.Group { return n.g }

func (n *Node) LeaderID() uint64 {
	if o := n.leaderOverride.Load(); o != 0 {
		return o
	}
	// A stopped group has no leader to report; 0 is "unknown", which every
	// caller already treats as not-leader-here.
	lead, _, _ := n.g.Status()
	return lead
}

func (n *Node) IsLeader() bool { return n.LeaderID() == n.cfg.NodeID }

// Deliver routes an inbound raft message to the PD group (rpc.Router).
func (n *Node) Deliver(group uint64, m *raftpb.Message) error {
	if group != PDGroup {
		return fmt.Errorf("pd: message for group %d arrived at PD", group)
	}
	return n.g.Step(m)
}

// Propose replicates a PD command and returns once this node has applied it.
func (n *Node) Propose(ctx context.Context, cmd []byte) error {
	if !n.IsLeader() {
		return fmt.Errorf("%w (leader is %d)", ErrNotLeader, n.LeaderID())
	}
	return dropped(n.g.ProposeWait(ctx, cmd))
}

// leadershipTimeout bounds one wait for a quorum to answer. It is below the
// client's timeout for one PD, so that a leader cut off from the others
// refuses in time for the client to ask the next.
const leadershipTimeout = time.Second

// leading is the term this node leads in, or ErrNotLeader.
func (n *Node) leading() (uint64, error) {
	lead, term, err := n.g.Status()
	if err != nil {
		return 0, err
	}
	if o := n.leaderOverride.Load(); o != 0 {
		lead = o
	}
	if lead != n.cfg.NodeID {
		return 0, fmt.Errorf("%w (leader is %d)", ErrNotLeader, lead)
	}
	return term, nil
}

// quorumRound returns the index a quorum agrees was committed when it was
// called. A node that believes it leads but can reach no quorum is refused
// as one that does not lead.
func (n *Node) quorumRound(ctx context.Context) (uint64, error) {
	rctx, cancel := context.WithTimeout(ctx, leadershipTimeout)
	defer cancel()
	idx, err := n.g.ReadIndexWait(rctx)
	if err != nil && rctx.Err() != nil && ctx.Err() == nil {
		return 0, fmt.Errorf("%w: no quorum confirmed it", ErrNotLeader)
	}
	return idx, err
}

// readBarrier returns once this node has applied everything the PD group
// had committed when the barrier was issued: a linearizable read point.
// See Server.GetNames for why leadership alone is not one.
func (n *Node) readBarrier(ctx context.Context) error {
	idx, err := n.quorumRound(ctx)
	if err != nil {
		return err
	}
	return n.g.WaitApplied(ctx, idx)
}

// stillLeading confirms that this node has led in term without a break, up
// to some moment after the call. A quorum answered it as leader, and none
// can have elected another in a later term before that.
func (n *Node) stillLeading(ctx context.Context, term uint64) error {
	if _, err := n.quorumRound(ctx); err != nil {
		return err
	}
	// A node that lost the lead passes its ReadIndex to the new leader,
	// which answers it. Its own term says so.
	now, err := n.leading()
	if err == nil && now != term {
		err = fmt.Errorf("%w: led in term %d, now in %d", ErrNotLeader, term, now)
	}
	return err
}

// persistWatermark is the TSO's durability hook.
//
// If it cannot commit, no timestamp is issued — which is the correct
// failure, not a degraded mode.
func (n *Node) persistWatermark(w int64) error {
	b, err := EncodeSetWatermark(w)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return dropped(n.g.ProposeWait(ctx, b))
}

// dropped says what a proposal raft would not take means here: PD's group
// takes them only from its leader.
func dropped(err error) error {
	if errors.Is(err, raft.ErrProposalDropped) {
		return fmt.Errorf("%w: %w", ErrNotLeader, err)
	}
	return err
}

// tsoRequest is one caller of Tso, waiting for a round.
type tsoRequest struct {
	ctx   context.Context
	count uint32
	reply chan tsoReply // buffered: the caller may have gone
}

type tsoReply struct {
	first uint64
	err   error
}

// Tso leases count timestamps, returning the first. Every timestamp is
// above all whose reply came before this call, whichever node gave it.
//
// Callers are answered in rounds, each one quorum round trip however many
// it answers; those that arrive during one wait for the next.
func (n *Node) Tso(ctx context.Context, count uint32) (uint64, error) {
	if lead := n.LeaderID(); lead != n.cfg.NodeID {
		return 0, fmt.Errorf("%w (leader is %d)", ErrNotLeader, lead)
	}
	r := &tsoRequest{ctx: ctx, count: count, reply: make(chan tsoReply, 1)}
	n.mu.Lock()
	n.tsoQueue = append(n.tsoQueue, r)
	if !n.tsoRunning {
		n.tsoRunning = true
		go n.serveTso()
	}
	n.mu.Unlock()
	select {
	case a := <-r.reply:
		return a.first, a.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// serveTso runs rounds until nobody is waiting. At most one runs.
func (n *Node) serveTso() {
	for {
		n.mu.Lock()
		batch := n.tsoQueue
		n.tsoQueue = nil
		if len(batch) == 0 {
			n.tsoRunning = false
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		n.tsoRound(batch)
	}
}

// tsoRound answers one batch of callers.
//
// The timestamps are allocated first and leadership confirmed after. The
// confirmation is what makes them safe to hand out: up to a moment later
// than every one of these calls began, no later leader had answered
// anybody. One that answers from then on starts at the watermark these
// timestamps are below.
func (n *Node) tsoRound(batch []*tsoRequest) {
	replies := make([]tsoReply, len(batch))
	err := n.allocate(batch, replies)
	for i, r := range batch {
		if err != nil {
			replies[i] = tsoReply{err: err}
		}
		r.reply <- replies[i]
	}
}

// allocate fills in the replies to batch. They are to be sent only if it
// returns no error.
func (n *Node) allocate(batch []*tsoRequest, replies []tsoReply) error {
	// Nobody's own context: the round is everybody's.
	ctx := context.Background()
	term, err := n.leading()
	if err != nil {
		return err
	}
	if err := n.ensureOracleForTerm(ctx, term); err != nil {
		return err
	}
	for i, r := range batch {
		if err := r.ctx.Err(); err != nil {
			replies[i].err = err
			continue
		}
		first, err := n.tso.Lease(r.count)
		if errors.Is(err, ErrBadLease) {
			replies[i].err = err // this caller's mistake
			continue
		}
		if err != nil {
			return err
		}
		replies[i].first = first
	}
	if n.cfg.afterAlloc != nil {
		n.cfg.afterAlloc()
	}
	return n.stillLeading(ctx, term)
}

// ensureOracleForTerm re-reads the persisted watermark on a leadership
// change.
//
// Without this, a node that becomes leader would keep serving from whatever
// `physical` its oracle held while it was a follower — a value it never
// persisted and that the previous leader may have already passed. The
// barrier is for the same reason: a new leader can hold the previous one's
// last watermark in its log without yet knowing that it committed.
//
// Only serveTso calls it.
func (n *Node) ensureOracleForTerm(ctx context.Context, term uint64) error {
	if n.tsoTerm == term {
		return nil
	}
	if err := n.readBarrier(ctx); err != nil {
		return err
	}
	n.tso.Recover(n.st.Watermark())
	n.tsoTerm = term
	return nil
}

// now is PD's clock, injectable so a test can control store liveness.
func (n *Node) now() time.Time { return time.UnixMilli(n.cfg.Clock.NowMilli()) }

// operatorsFor returns the operators the scheduler wants this store to run,
// for a leader in term.
func (n *Node) operatorsFor(store, term uint64, d *Directory) []*rpc.Operator {
	n.sched.Lead(term)
	return n.sched.OperatorsFor(store, d, n.now())
}

// stepDownForTest makes this node report a different leader. Test-only.
//
// It sets an override rather than stopping the group: a stopped group has
// NO leader, which is a different condition (Unavailable) from being a
// follower (FailedPrecondition with a redirect), and the redirect path is
// what the tests need to exercise. Only in-package _test files use it;
// production code reads leadership through LeaderID, which honours the
// override transparently.
func (n *Node) stepDownForTest() {
	n.leaderOverride.Store(^uint64(0))
}

func (n *Node) Close() error {
	var first error
	n.closeOnce.Do(func() {
		if n.gsrv != nil {
			// Stop, not GracefulStop: the raft stream is long-lived and
			// ends only when the peer closes it.
			n.gsrv.Stop()
		}
		if n.g != nil {
			n.g.Stop()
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

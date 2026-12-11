package pd

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	// Clock is PD's clock, injectable for tests.
	Clock Clock
	// Listener, when set, is used instead of dialling Addr — the node
	// takes ownership and closes it. See cluster.Config.Listener for why
	// this exists: reserving a port and binding it later is a race against
	// every other consumer of the ephemeral range, this process's own
	// loopback dials included.
	Listener net.Listener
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
	// before serving anything.
	tsoTerm uint64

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
	n.sched = NewScheduler(SchedulerConfig{
		Timeouts:  cfg.Timeouts,
		Replicas:  cfg.Sizing.Replicas,
		SplitSize: cfg.Sizing.SplitSize, MergeSize: cfg.Sizing.MergeSize,
		NoSplit: cfg.Sizing.NoSplit, NoMerge: cfg.Sizing.NoMerge,
	})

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
		Apply:       n.st.Apply,
		Transport:   n.tr.ForGroup(PDGroup),
		TickMS:      cfg.TickMS,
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
	go func() { _ = n.gsrv.Serve(n.lis) }()
	return n, nil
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
	return n.g.ProposeWait(ctx, cmd)
}

// readBarrier returns once this node has applied everything the PD group
// had committed when the barrier was issued: a linearizable read point.
// See Server.GetNames for why leadership alone is not one.
func (n *Node) readBarrier(ctx context.Context) error {
	idx, err := n.g.ReadIndexWait(ctx)
	if err != nil {
		return err
	}
	return n.g.WaitApplied(ctx, idx)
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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return n.g.ProposeWait(ctx, b)
}

// Tso leases count timestamps, returning the first.
func (n *Node) Tso(ctx context.Context, count uint32) (uint64, error) {
	if lead := n.LeaderID(); lead != n.cfg.NodeID {
		return 0, fmt.Errorf("%w (leader is %d)", ErrNotLeader, lead)
	}
	_, term, err := n.g.Status()
	if err != nil {
		return 0, err
	}
	if err := n.ensureOracleForTerm(term); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return n.tso.Lease(count)
}

// ensureOracleForTerm re-reads the persisted watermark on a leadership
// change.
//
// Without this, a node that becomes leader would keep serving from whatever
// `physical` its oracle held while it was a follower — a value it never
// persisted and that the previous leader may have already passed.
func (n *Node) ensureOracleForTerm(term uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.tsoTerm == term {
		return nil
	}
	n.tso.Recover(n.st.Watermark())
	n.tsoTerm = term
	return nil
}

// now is PD's clock, injectable so a test can control store liveness.
func (n *Node) now() time.Time { return time.UnixMilli(n.cfg.Clock.NowMilli()) }

// operatorsFor returns the operators the scheduler wants this store to run.
func (n *Node) operatorsFor(store uint64) []*rpc.Operator {
	return n.sched.OperatorsFor(store, n.st.Directory(), n.now())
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

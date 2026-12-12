package pd

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/rpc"
)

// fixedClock does not move on its own.
type fixedClock struct{ ms atomic.Int64 }

func (c *fixedClock) NowMilli() int64 { return c.ms.Load() }

// net3 is a three-node PD whose clocks stand still and whose raft messages
// a test can drop or change.
type net3 struct {
	nodes  map[uint64]*Node
	clocks map[uint64]*fixedClock

	mu     sync.Mutex
	filter func(from uint64, m *raftpb.Message) bool
}

const net3Epoch = int64(1_800_000_000_000)

func startNet3(t *testing.T, tweak func(*Config)) *net3 {
	t.Helper()
	n3 := &net3{clocks: map[uint64]*fixedClock{}}
	n3.nodes = threePDWith(t, func(c *Config) {
		clock := &fixedClock{}
		clock.ms.Store(net3Epoch)
		id := c.NodeID
		n3.clocks[id] = clock
		c.Clock = clock
		c.sendFilter = func(m *raftpb.Message) bool {
			n3.mu.Lock()
			defer n3.mu.Unlock()
			return n3.filter == nil || n3.filter(id, m)
		}
		if tweak != nil {
			tweak(c)
		}
	})
	waitFor(t, "PD leader", func() bool { return leaderOf(n3.nodes) != 0 })
	return n3
}

func (n3 *net3) setFilter(f func(from uint64, m *raftpb.Message) bool) {
	n3.mu.Lock()
	defer n3.mu.Unlock()
	n3.filter = f
}

// isolate cuts id off and stops its raft clock, so that it goes on
// believing what it believes: a node stalled for longer than an election.
func (n3 *net3) isolate(id uint64) {
	n3.nodes[id].g.SetTickInterval(time.Hour)
	n3.setFilter(func(from uint64, m *raftpb.Message) bool { return from != id && m.GetTo() != id })
}

// newLeader waits for a leader other than old and returns it.
func (n3 *net3) newLeader(t *testing.T, old uint64) *Node {
	t.Helper()
	var lead *Node
	waitFor(t, "a new PD leader", func() bool {
		for id, n := range n3.nodes {
			if id != old && n.IsLeader() {
				lead = n
				return true
			}
		}
		return false
	})
	return lead
}

func mustTso(t *testing.T, n *Node) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ts, err := n.Tso(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

// An old leader that still believes it leads must not answer once another
// has: what it would hand out is below what the other already did.
func TestAnIsolatedOldLeaderHandsOutNoTimestamp(t *testing.T) {
	n3 := startNet3(t, nil)
	old := n3.nodes[leaderOf(n3.nodes)]
	mustTso(t, old)

	n3.isolate(old.cfg.NodeID)
	high := mustTso(t, n3.newLeader(t, old.cfg.NodeID))

	if !old.IsLeader() {
		t.Fatal("the old leader no longer believes it leads; the test shows nothing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ts, err := old.Tso(ctx, 1)
	if err == nil {
		t.Fatalf("the old leader handed out %d after the new one had handed out %d", ts, high)
	}
	if !errors.Is(err, ErrNotLeader) {
		t.Errorf("refused with %v, want ErrNotLeader", err)
	}
}

// A new leader whose clock is behind, and which has not yet learned that
// the old leader's watermark committed, must not start below it.
func TestANewLeaderWithASlowClockStartsAboveTheOldOne(t *testing.T) {
	n3 := startNet3(t, nil)
	old := n3.nodes[leaderOf(n3.nodes)]
	oldID := old.cfg.NodeID
	for id, c := range n3.clocks {
		if id != oldID {
			c.ms.Add(-10_000)
		}
	}
	waitFor(t, "every node to have applied the same", func() bool {
		for _, n := range n3.nodes {
			if n.g.AppliedIndex() != old.g.AppliedIndex() {
				return false
			}
		}
		return true
	})
	// The others log the watermark but do not learn that it committed.
	known := old.g.AppliedIndex()
	n3.setFilter(func(from uint64, m *raftpb.Message) bool {
		if from == oldID && m.GetCommit() > known {
			m.Commit = proto.Uint64(known)
		}
		return true
	})
	high := mustTso(t, old)

	// The old leader dies; nothing its successor appends commits for now.
	n3.setFilter(func(from uint64, m *raftpb.Message) bool {
		return from != oldID && m.GetTo() != oldID && m.GetType() != raftpb.MsgAppResp
	})
	_ = old.Close()
	delete(n3.nodes, oldID)
	lead := n3.newLeader(t, oldID)
	if w := lead.st.Watermark(); w != 0 {
		t.Fatalf("the new leader already knows watermark %d; the test shows nothing", w)
	}
	release := time.AfterFunc(300*time.Millisecond, func() {
		n3.setFilter(func(from uint64, m *raftpb.Message) bool { return m.GetTo() != oldID })
	})
	defer release.Stop()
	if ts := mustTso(t, lead); ts <= high {
		t.Fatalf("the new leader handed out %d, at or below the old one's %d", ts, high)
	}
}

// A leader paused with a timestamp in hand, while another is elected and
// answers, must not hand it out when it resumes.
func TestALeaderPausedBeforeReplyingHandsOutNothing(t *testing.T) {
	var hold atomic.Bool
	paused, resume := make(chan struct{}), make(chan struct{})
	n3 := startNet3(t, func(c *Config) {
		c.afterAlloc = func() {
			if hold.CompareAndSwap(true, false) {
				close(paused)
				<-resume
			}
		}
	})
	old := n3.nodes[leaderOf(n3.nodes)]
	mustTso(t, old)

	hold.Store(true)
	type reply struct {
		ts  uint64
		err error
	}
	got := make(chan reply, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		ts, err := old.Tso(ctx, 1)
		got <- reply{ts, err}
	}()
	<-paused
	n3.isolate(old.cfg.NodeID)
	high := mustTso(t, n3.newLeader(t, old.cfg.NodeID))
	n3.setFilter(nil)
	close(resume)
	if r := <-got; r.err == nil {
		t.Fatalf("the paused leader handed out %d after the new one had handed out %d", r.ts, high)
	} else if !errors.Is(r.err, ErrNotLeader) {
		t.Errorf("refused with %v, want ErrNotLeader", r.err)
	}
}

// Nor may it answer about the directory: the new leader may have changed it.
func TestAnIsolatedOldLeaderAnswersNothingAboutTheDirectory(t *testing.T) {
	n3 := startNet3(t, nil)
	old := n3.nodes[leaderOf(n3.nodes)]
	s := NewServer(old)
	boot := &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "s1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := s.Bootstrap(ctx, boot); err != nil {
		t.Fatal(err)
	}
	n3.isolate(old.cfg.NodeID)
	n3.newLeader(t, old.cfg.NodeID)

	for name, call := range map[string]func() error{
		"GetDirectory": func() error { _, err := s.GetDirectory(ctx, nil); return err },
		"Bootstrap":    func() error { _, err := s.Bootstrap(ctx, boot); return err },
		"RequestOperator": func() error {
			_, err := s.RequestOperator(ctx, &rpc.RequestOperatorRequest{Kind: rpc.Operator_SPLIT, PartitionId: 1})
			return err
		},
	} {
		if err := call(); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%s answered %v, want FailedPrecondition", name, err)
		}
	}
}

// Callers at once share rounds, and one caller's bad request is its own.
func TestConcurrentTimestampsAreDistinct(t *testing.T) {
	n := singlePD(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	seen := map[uint64]bool{}
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			ts, err := n.Tso(ctx, 1)
			mu.Lock()
			defer mu.Unlock()
			if err != nil || seen[ts] {
				t.Errorf("got %d, %v (already handed out: %v)", ts, err, seen[ts])
			}
			seen[ts] = true
		})
		wg.Go(func() {
			if _, err := n.Tso(ctx, MaxLogical+2); !errors.Is(err, ErrLeaseTooLarge) {
				t.Errorf("a lease too large got %v", err)
			}
		})
	}
	wg.Wait()
}

// A split planned in an earlier leadership is not delivered in a later
// one: the leader in between may have given its id to another.
func TestALaterTermForgetsEarlierOperators(t *testing.T) {
	s := NewScheduler(SchedulerConfig{})
	s.Lead(3)
	s.inflight[1] = inflightOp{op: &rpc.Operator{Kind: rpc.Operator_SPLIT, PartitionId: 1, NewPartitionId: 9}}
	s.Lead(3)
	if len(s.inflight) != 1 {
		t.Error("the same term forgot an operator")
	}
	s.Lead(5)
	if len(s.inflight) != 0 {
		t.Error("a later term kept an operator")
	}
}

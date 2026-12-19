package raftx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/testkit"
)

// recordingTransport captures outbound messages.
// raftpb messages are protobuf-v2 generated and carry an internal mutex, so
// they are held by pointer — copying one by value is a vet error.
type recordingTransport struct {
	mu   sync.Mutex
	msgs []*raftpb.Message
}

func (r *recordingTransport) Send(msgs []*raftpb.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, msgs...)
}

func (r *recordingTransport) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

// applyLog records the entries handed to the state machine.
type applyLog struct {
	mu   sync.Mutex
	data [][]byte
}

func (a *applyLog) apply(_ uint64, b []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.data = append(a.data, append([]byte(nil), b...))
	return nil
}

func (a *applyLog) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.data)
}

func (a *applyLog) at(i int) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.data[i]
}

// startSingleNode brings up a one-voter group and waits for it to elect
// itself, which is the precondition for any proposal to be accepted.
func startSingleNode(t *testing.T, apply ApplyFunc, tr Transport) *Group {
	t.Helper()
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       []raft.Peer{{ID: 1}},
		Apply:       apply,
		Transport:   tr,
		TickMS:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	return g
}

// waitFor polls cond until it holds, failing the test after a scaled 20s:
// a trio applying 20000 entries under -race on a 2-core runner needs more
// than the 5s this once allowed.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	testkit.WaitFor(t, 20*time.Second, cond, "%s", what)
}

// leadership is who a group's member saw leading, and in which term.
type leadership struct{ lead, term uint64 }

// leadershipOf is what g sees now.
func leadershipOf(t *testing.T, g *Group) leadership {
	t.Helper()
	lead, term, err := g.Status()
	if err != nil {
		t.Fatal(err)
	}
	return leadership{lead, term}
}

// heldOn reports whether g still sees the same leader in the same term.
func (l leadership) heldOn(g *Group) bool {
	lead, term, err := g.Status()
	return err == nil && lead == l.lead && term == l.term
}

// untilLeadershipHolds runs scenario as a subtest, again if it reports that
// leadership moved while it ran, up to three times. A test of what one
// leader does (its pins, its builds, its forwarding) cannot judge a run in
// which another took over: such a run is inconclusive, neither a pass nor
// a failure. Three moves in a row fail the test.
func untilLeadershipHolds(t *testing.T, scenario func(t *testing.T) (moved bool)) {
	t.Helper()
	for attempt := 1; attempt <= 3; attempt++ {
		moved := false
		ok := t.Run(fmt.Sprintf("attempt%d", attempt), func(t *testing.T) {
			if moved = scenario(t); moved {
				t.Skip("leadership moved during the run: inconclusive")
			}
		})
		if !ok || !moved {
			return
		}
	}
	t.Fatal("leadership moved in each of three runs")
}

// B3: raft.RawNode is not goroutine-safe — raft.Node is. Propose, Step,
// ReadIndex and Campaign were exported for arbitrary goroutines while the
// loop concurrently ran Tick/Ready/Advance. Run with -race.
func TestConcurrentProposalsAreSerialized(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})

	const writers, each = 8, 50
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if err := g.Propose([]byte{byte(w), byte(i)}); err != nil {
					t.Errorf("propose: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	waitFor(t, "all proposals applied", func() bool { return log.count() >= writers*each })
}

// B3 (cont.): the read and status paths race with the loop too.
func TestConcurrentReadIndexAndStatus(t *testing.T) {
	g := startSingleNode(t, func(uint64, []byte) error { return nil }, &recordingTransport{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = g.ReadIndex([]byte("ctx"))
				_ = g.LeaderID()
			}
		}()
	}
	wg.Wait()
}

// B4: Apply was nil-guarded but Transport was not, so a config without a
// transport nil-dereferenced on the loop goroutine — a panic the caller
// cannot recover, taking the process down.
func TestStartGroupRejectsMissingTransport(t *testing.T) {
	_, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1,
		Peers: []raft.Peer{{ID: 1}},
		Apply: func(uint64, []byte) error { return nil },
	})
	if err == nil {
		t.Fatal("StartGroup with no Transport returned nil error")
	}
}

func TestStartGroupRejectsMissingApply(t *testing.T) {
	_, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1,
		Peers:     []raft.Peer{{ID: 1}},
		Transport: &recordingTransport{},
	})
	if err == nil {
		t.Fatal("StartGroup with no Apply returned nil error")
	}
}

func TestStartGroupRejectsZeroSelf(t *testing.T) {
	_, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Peers:       []raft.Peer{{ID: 1}},
		Apply:       func(uint64, []byte) error { return nil },
		Transport:   &recordingTransport{},
	})
	if err == nil {
		t.Fatal("StartGroup with Self == 0 returned nil error")
	}
}

// D2: Ready was drained only when a tick fired, so a proposal waited up to
// TickMS before its entries were even persisted. With a 500ms tick a
// proposal must still apply promptly.
func TestProposalAppliesWithoutWaitingForATick(t *testing.T) {
	log := &applyLog{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1,
		Peers:     []raft.Peer{{ID: 1}},
		Apply:     log.apply,
		Transport: &recordingTransport{},
		TickMS:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })

	// Now slow the ticker right down; the proposal must not wait for it. A
	// tick a minute apart is far beyond any bound a slow runner needs, so a
	// proposal drained only on a tick fails however the bound is scaled.
	g.SetTickInterval(time.Minute)
	start := time.Now()
	if err := g.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "proposal applied", func() bool { return log.count() >= 1 })
	if elapsed, limit := time.Since(start), testkit.Scale(time.Second); elapsed > limit {
		t.Errorf("proposal took %v, over %v; Ready is only being drained on a tick", elapsed, limit)
	}
}

// D3: raft emits EntryConfChangeV2 for joint-consensus changes. Only
// EntryConfChange was handled, so those entries fell through the switch and
// ApplyConfChange was never called — the membership change was silently
// lost and the group's ConfState diverged from its log.
func TestConfChangeV2IsApplied(t *testing.T) {
	g := startSingleNode(t, func(uint64, []byte) error { return nil }, &recordingTransport{})

	typ := raftpb.ConfChangeAddLearnerNode
	id := uint64(2)
	cc := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: &typ, NodeId: &id}},
	}
	if err := g.ProposeConfChange(cc); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "learner in ConfState", func() bool {
		for _, id := range g.ConfState().Learners {
			if id == 2 {
				return true
			}
		}
		return false
	})
}

// The v1 ConfChange encoding must keep working alongside V2.
func TestConfChangeV1IsApplied(t *testing.T) {
	g := startSingleNode(t, func(uint64, []byte) error { return nil }, &recordingTransport{})
	typ := raftpb.ConfChangeAddLearnerNode
	id := uint64(3)
	cc := &raftpb.ConfChange{Type: &typ, NodeId: &id}
	if err := g.ProposeConfChange(cc); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "learner in ConfState", func() bool {
		for _, id := range g.ConfState().Learners {
			if id == 3 {
				return true
			}
		}
		return false
	})
}

// B4: the validated Transport is actually used — a group with peers it
// cannot reach keeps handing outbound messages to it.
func TestTransportReceivesOutboundMessages(t *testing.T) {
	tr := &recordingTransport{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 9, Self: 1,
		Peers:     []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}},
		Apply:     func(uint64, []byte) error { return nil },
		Transport: tr,
		TickMS:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()
	waitFor(t, "messages sent to peers", func() bool { return tr.count() > 0 })
}

// D11: Stop was a bare close(), so a second call panicked on a double
// close. Shutdown paths call it more than once.
func TestStopIsIdempotent(t *testing.T) {
	g := startSingleNode(t, func(uint64, []byte) error { return nil }, &recordingTransport{})
	g.Stop()
	g.Stop()
}

// After Stop, the mutating entry points report the group is gone rather
// than blocking forever on a loop that is no longer running.
func TestProposeAfterStopReturnsErrStopped(t *testing.T) {
	g := startSingleNode(t, func(uint64, []byte) error { return nil }, &recordingTransport{})
	g.Stop()
	if err := g.Propose([]byte("x")); err != ErrStopped {
		t.Errorf("Propose after Stop = %v, want ErrStopped", err)
	}
	if err := g.Step(&raftpb.Message{}); err != ErrStopped {
		t.Errorf("Step after Stop = %v, want ErrStopped", err)
	}
	if err := g.Campaign(); err != ErrStopped {
		t.Errorf("Campaign after Stop = %v, want ErrStopped", err)
	}
}

// An empty partition has nothing to snapshot (index 0, no payload). That
// is "nothing to do", not a failure: the old code returned the state
// machine's error from maybeSnapshot, and drainReady treats any error as
// fatal — so a healthy empty partition wedged its own group permanently.
func TestEmptySnapshotDoesNotStopTheGroup(t *testing.T) {
	var calls atomic.Int64
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1,
		Peers:     []raft.Peer{{ID: 1}},
		Apply:     func(uint64, []byte) error { return nil },
		Transport: &recordingTransport{},
		TickMS:    1,
		Snapshot: func() (uint64, []byte, error) {
			calls.Add(1)
			return 0, nil, nil
		},
		SnapshotEntries: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })

	for i := 0; i < 10; i++ {
		if err := g.Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "snapshot attempted", func() bool { return calls.Load() > 0 })
	// Let any fatal drainReady error land.
	time.Sleep(20 * time.Millisecond)
	if err := g.Err(); err != nil {
		t.Fatalf("group stopped after an empty snapshot: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.ProposeWait(ctx, []byte("still-alive")); err != nil {
		t.Fatalf("group wedged after an empty snapshot: %v", err)
	}
}

// A proposal's data reaches the state machine intact and in order.
func TestProposalsApplyInOrder(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	for i := 0; i < 10; i++ {
		if err := g.Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "10 entries applied", func() bool { return log.count() >= 10 })
	log.mu.Lock()
	defer log.mu.Unlock()
	for i := 0; i < 10; i++ {
		if len(log.data[i]) != 1 || log.data[i][0] != byte(i) {
			t.Fatalf("entry %d = %v", i, log.data[i])
		}
	}
}

// A request the loop ran is answered with fn's own result, even when the
// loop stopped right after it -- stopped by what fn did, as a Step of a
// snapshot the state machine refuses stops it. Both are ready by the time
// the caller looks; told "stopped", a caller whose Step went in would take
// its own message for the failure (found as a cluster test failing at the
// Step of the snapshot it meant the group to refuse).
func TestARequestRunBeforeTheLoopStoppedReturnsItsOwnResult(t *testing.T) {
	g := &Group{done: make(chan struct{}), failErr: errors.New("refused")}
	close(g.done)
	for i := 0; i < 200; i++ {
		reply := make(chan error, 1)
		reply <- nil
		if err := g.awaitReply(context.Background(), reply); err != nil {
			t.Fatalf("attempt %d: a request that ran returned %v", i, err)
		}
	}
}

package raftx

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
)

// A leader must be able to answer its own read barrier, and the index it
// returns must cover everything committed before the call.
func TestReadIndexWaitReturnsACommittedIndex(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range []string{"a", "b", "c"} {
		if err := g.ProposeWait(ctx, []byte(s)); err != nil {
			t.Fatal(err)
		}
	}

	idx, err := g.ReadIndexWait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Three proposals, plus the bootstrap conf change and the empty entry
	// raft appends on election: the read index must be at least 3.
	if idx < 3 {
		t.Errorf("ReadIndexWait = %d, want >= 3 (it must cover the committed writes)", idx)
	}

	// A second barrier must not reuse the first one's context and must still
	// answer — a stale key left in the map would make this hang.
	if _, err := g.ReadIndexWait(ctx); err != nil {
		t.Fatalf("second ReadIndexWait: %v", err)
	}
}

// Without a leader there is nothing to answer the barrier, so the call must
// end at the caller's deadline instead of hanging. TickMS is set high enough
// that the node cannot reach its election timeout during the test — otherwise
// it would elect itself and answer.
func TestReadIndexWaitTimesOutWithoutALeader(t *testing.T) {
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       []raft.Peer{{ID: 1}},
		Apply:       (&applyLog{}).apply,
		Transport:   &recordingTransport{},
		TickMS:      3_600_000, // one hour: never ticks into an election
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	if g.LeaderID() != 0 {
		t.Fatal("test premise: the group elected a leader")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := g.ReadIndexWait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("ReadIndexWait = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("ReadIndexWait took %v to honour a 150ms deadline", d)
	}
}

// Abandoned barriers must not accumulate.
func TestReadIndexWaitCleansUpItsWaiter(t *testing.T) {
	g := startSingleNode(t, (&applyLog{}).apply, &recordingTransport{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := g.ReadIndexWait(ctx); err != nil {
		t.Fatal(err)
	}
	g.readMu.Lock()
	n := len(g.readers)
	g.readMu.Unlock()
	if n != 0 {
		t.Errorf("%d read barriers left registered, want 0", n)
	}
}

// A stopped group must report why rather than blocking its callers.
func TestReadIndexWaitAfterStopReturnsErrStopped(t *testing.T) {
	g := startSingleNode(t, (&applyLog{}).apply, &recordingTransport{})
	g.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := g.ReadIndexWait(ctx); !errors.Is(err, ErrStopped) {
		t.Errorf("ReadIndexWait after Stop = %v, want ErrStopped", err)
	}
}

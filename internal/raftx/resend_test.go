package raftx

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/testkit"
)

// propDropper loses the first n proposals a follower forwards, as a leader
// that steps down loses what it accepted: with no error to anyone.
type propDropper struct {
	*memEnd
	n    *atomic.Int64
	seen *atomic.Int64
}

func (d *propDropper) Send(msgs []*raftpb.Message) {
	var keep []*raftpb.Message
	for _, m := range msgs {
		if m.GetType() == raftpb.MsgProp {
			d.seen.Add(1)
			if d.n.Add(-1) >= 0 {
				continue
			}
		}
		keep = append(keep, m)
	}
	d.memEnd.Send(keep)
}

// startDropping is three groups on one network, every forwarded proposal
// through a dropper, and a follower among them.
//
// TickMS is 10, not 1: the tests count what one follower forwards to one
// leader, and a 10-20ms election timeout let a loaded -race runner elect
// anew mid-proposal (the forward dropped, or the follower itself leading).
// Each test still checks that leadership held, and runs again if not.
func startDropping(t *testing.T, apply ApplyFunc) (follower *Group, drop, seen *atomic.Int64) {
	t.Helper()
	net := &memNet{groups: map[uint64]*Group{}, isolated: map[uint64]bool{}, holdFrom: map[uint64]bool{}}
	drop, seen = &atomic.Int64{}, &atomic.Int64{}
	for id := uint64(1); id <= 3; id++ {
		g, err := StartGroup(GroupConfig{
			PartitionID: 1, Self: id, Peers: []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}, TickMS: 10,
			Apply: apply, Transport: &propDropper{memEnd: &memEnd{net: net, self: id}, n: drop, seen: seen},
			ResendAfter: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(g.Stop)
		net.set(func() { net.groups[id] = g })
	}
	waitFor(t, "a leader every group knows", func() bool {
		l := net.groups[1].LeaderID()
		return l != 0 && net.groups[2].LeaderID() == l && net.groups[3].LeaderID() == l
	})
	for id, g := range net.groups {
		if g.LeaderID() != id {
			return g, drop, seen
		}
	}
	t.Fatal("no follower")
	return nil, nil, nil
}

func TestALostProposalIsSentAgain(t *testing.T) {
	untilLeadershipHolds(t, func(t *testing.T) bool {
		g, drop, _ := startDropping(t, func(uint64, []byte) error { return nil })
		was := leadershipOf(t, g)
		drop.Store(3)
		ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(5*time.Second))
		defer cancel()
		slow := 0
		err := g.ProposeResend(ctx, []byte("x"), true, func() { slow++ })
		if !was.heldOn(g) {
			return true
		}
		if err != nil {
			t.Fatalf("ProposeResend = %v, want the resent proposal applied", err)
		}
		if slow != 1 {
			t.Errorf("onSlow ran %d times, want once", slow)
		}
		return false
	})
}

// A command that may not be applied twice is never sent twice; its caller
// still hears that the first attempt is slow.
func TestALostProposalThatMayNotBeResentWaits(t *testing.T) {
	untilLeadershipHolds(t, func(t *testing.T) bool {
		g, drop, seen := startDropping(t, func(uint64, []byte) error { return nil })
		was := leadershipOf(t, g)
		drop.Store(100)
		before := seen.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		slow := 0
		err := g.ProposeResend(ctx, []byte("x"), false, func() { slow++ })
		if !was.heldOn(g) {
			return true
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("ProposeResend = %v, want the context's end", err)
		}
		if n := seen.Load() - before; n != 1 || slow != 1 {
			t.Errorf("sent %d times, onSlow ran %d times; want 1 and 1", n, slow)
		}
		return false
	})
}

// ProposeWait is the caller that has not said what a second copy would do.
func TestProposeWaitSendsOnce(t *testing.T) {
	untilLeadershipHolds(t, func(t *testing.T) bool {
		g, drop, seen := startDropping(t, func(uint64, []byte) error { return nil })
		was := leadershipOf(t, g)
		drop.Store(100)
		before := seen.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		err := g.ProposeWait(ctx, []byte("x"))
		if !was.heldOn(g) {
			return true
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("ProposeWait = %v, want the context's end", err)
		}
		if n := seen.Load() - before; n != 1 {
			t.Errorf("sent %d times, want once", n)
		}
		return false
	})
}

// The first copy's verdict is the caller's, whatever a later copy meets.
func TestTheFirstAppliedCopyAnswersTheProposer(t *testing.T) {
	var applies atomic.Int64
	boom := errors.New("second copy")
	g := startSingleNode(t, func(uint64, []byte) error {
		if applies.Add(1) == 1 {
			time.Sleep(100 * time.Millisecond) // past the resend bound
			return nil
		}
		return Reject(boom)
	}, &recordingTransport{})
	g.cfg.ResendAfter = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.ProposeResend(ctx, []byte("x"), true, nil); err != nil {
		t.Errorf("ProposeResend = %v, want the first copy's verdict", err)
	}
}

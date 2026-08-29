package raftx

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// The envelope has to survive a round trip, and a short entry must be an
// error rather than a panic on a slice bound.
func TestProposalEnvelopeRoundTrips(t *testing.T) {
	got := encodeProposal(7, 42, []byte("payload"))
	proposer, seq, payload, err := decodeProposal(got)
	if err != nil {
		t.Fatal(err)
	}
	if proposer != 7 || seq != 42 || !bytes.Equal(payload, []byte("payload")) {
		t.Errorf("decodeProposal = %d, %d, %q; want 7, 42, payload", proposer, seq, payload)
	}
	if _, _, _, err := decodeProposal([]byte{1, 2, 3}); err == nil {
		t.Error("a short entry decoded without an error")
	}
	// An empty payload is legitimate — it is what a caller proposing nothing
	// produces, and it must not be confused with a truncated entry.
	if _, _, p, err := decodeProposal(encodeProposal(1, 1, nil)); err != nil || len(p) != 0 {
		t.Errorf("empty payload round trip = %q, %v", p, err)
	}
}

// ProposeWait must not return until this node has applied the entry.
func TestProposeWaitReturnsAfterApply(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.ProposeWait(ctx, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	// No waitFor: the point of ProposeWait is that the entry is already
	// applied by the time it returns.
	if n := log.count(); n != 1 {
		t.Fatalf("applied %d entries when ProposeWait returned, want 1", n)
	}
	if got := log.at(0); !bytes.Equal(got, []byte("hello")) {
		t.Errorf("Apply saw %q, want hello — the envelope was not stripped", got)
	}
}

// A state machine that REJECTS a write must reach the caller. It is not a
// group failure: every replica rejects the same bytes the same way, so the
// error is a decision the cluster made and the group carries on.
func TestProposeWaitSurfacesARejection(t *testing.T) {
	boom := errors.New("constraint violation")
	g := startSingleNode(t,
		func(uint64, []byte) error { return Reject(boom) }, &recordingTransport{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := g.ProposeWait(ctx, []byte("bad"))
	if !errors.Is(err, boom) {
		t.Errorf("ProposeWait = %v, want the apply error", err)
	}
	// The wrapper must be transparent: a caller matching on the message,
	// which is what an error that has crossed a process boundary has to do,
	// still sees what the state machine said.
	if err == nil || err.Error() != boom.Error() {
		t.Errorf("ProposeWait error message = %q, want %q", err, boom)
	}
	if err := g.Err(); err != nil {
		t.Errorf("a rejection stopped the group: %v", err)
	}
}

// An UNMARKED apply error is a fault, and a fault must stop the group.
//
// This is the other half of the rejection contract and the more important
// one. An error the state machine did not mark is one it cannot promise the
// other replicas also hit — a failed store read, a bad disk. Acking it would
// tell the proposer the cluster rejected its write while this replica alone
// quietly skipped it, and because the applied indexes still agree afterwards,
// nothing would ever trigger a catch-up. Stopping is loud, recoverable by
// restart, and cannot diverge.
func TestAnUnmarkedApplyErrorStopsTheGroup(t *testing.T) {
	boom := errors.New("badger: read error")
	g := startSingleNode(t, func(uint64, []byte) error { return boom }, &recordingTransport{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.ProposeWait(ctx, []byte("bad")); !errors.Is(err, boom) {
		t.Errorf("ProposeWait = %v, want the underlying fault", err)
	}
	// Err reports the fault rather than a bare "stopped", so an operator is
	// told the disk failed instead of being told the group went away.
	gerr := g.Err()
	if !errors.Is(gerr, boom) {
		t.Fatalf("Err = %v, want the apply fault that stopped the group", gerr)
	}
	if !strings.Contains(gerr.Error(), "apply index") {
		t.Errorf("Err = %q, want it to name the index that could not be applied", gerr)
	}
}

// Reject(nil) is nil, so a state machine can wrap unconditionally.
func TestRejectPassesNilThrough(t *testing.T) {
	if err := Reject(nil); err != nil {
		t.Errorf("Reject(nil) = %v, want nil", err)
	}
	if IsRejection(nil) {
		t.Error("IsRejection(nil) is true")
	}
	if IsRejection(errors.New("plain")) {
		t.Error("an unwrapped error reported as a rejection")
	}
}

// A proposal that raft accepts but never commits must end at the caller's
// deadline rather than hanging forever.
//
// Getting there deterministically takes some setup. The node starts as a
// single voter so it can elect itself, then adds an absent second voter: the
// conf-change entry itself commits under the OLD configuration (quorum 1),
// and from the moment it applies, quorum is 2 of 2 and nothing else can ever
// commit. Ticking is stopped first so CheckQuorum does not make the leader
// step down and start rejecting proposals outright — the point is an accepted
// proposal that goes nowhere, not a rejected one.
//
// Note what this test canNOT be: parking the apply loop inside Apply does not
// work, because ProposeWait would then block submitting to the loop in do()
// and never reach its ctx select at all.
func TestProposeWaitRespectsTheDeadline(t *testing.T) {
	g := startSingleNode(t, (&applyLog{}).apply, &recordingTransport{})
	g.SetTickInterval(time.Hour) // no elections, no CheckQuorum step-down

	typ, id := raftpb.ConfChangeAddNode, uint64(2)
	if err := g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the absent voter joins", func() bool {
		return len(g.ConfState().GetVoters()) == 2
	})

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := g.ProposeWait(ctx, []byte("never commits"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ProposeWait = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("ProposeWait took %v to honour a 150ms deadline", d)
	}
}

// An abandoned wait must not leak its entry in the waiter map, or a
// long-running node accumulates one channel per timed-out write.
func TestProposeWaitCleansUpItsWaiter(t *testing.T) {
	g := startSingleNode(t, (&applyLog{}).apply, &recordingTransport{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.ProposeWait(ctx, []byte("x")); err != nil {
		t.Fatal(err)
	}
	g.pendMu.Lock()
	n := len(g.pending)
	g.pendMu.Unlock()
	if n != 0 {
		t.Errorf("%d waiters left registered after ProposeWait returned", n)
	}
}

// Fire-and-forget Propose still works and registers nothing.
func TestProposeRegistersNoWaiter(t *testing.T) {
	log := &applyLog{}
	g := startSingleNode(t, log.apply, &recordingTransport{})
	if err := g.Propose([]byte("fire")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "entry applied", func() bool { return log.count() == 1 })
	g.pendMu.Lock()
	n := len(g.pending)
	g.pendMu.Unlock()
	if n != 0 {
		t.Errorf("Propose registered %d waiters, want 0", n)
	}
}

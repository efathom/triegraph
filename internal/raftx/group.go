// Package raftx wires etcd-io/raft (v3.7) into per-partition Raft groups
// (spec §7.1). One Group = one partition's consensus unit. Groups on a
// node share the transport and apply pools (NebulaGraph lesson).
package raftx

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/snapfile"
)

// ApplyFunc applies one committed entry to the partition state machine
// (Badger batch + arena/index updates).
//
// index is the Raft index of the entry. A state machine that persists its
// own applied index needs it, and must record that index in the SAME atomic
// write as the data — otherwise a crash between the two leaves the store and
// the log disagreeing about what has been applied.
//
// It runs on the group's loop goroutine and MUST NOT call back into the
// Group — Propose and friends wait for that same goroutine, so a re-entrant
// call deadlocks.
type ApplyFunc func(index uint64, data []byte) error

// SnapshotFunc asks the state machine for a dump of itself.
//
// PD's group is what uses it: its state machine lives in memory and is
// small, so it is dumped whole, recorded in the log store and sent in line
// (GroupConfig.Snapshot). Partitions build copies on demand instead
// (GroupConfig.OpenSnapshot). This path is live for PD, not left over.
//
// It returns the index the dump corresponds to rather than taking one,
// because only the state machine knows how far it has actually persisted —
// the Raft store's applied index can be ahead of the data (see
// GroupConfig.Applied).
type SnapshotFunc func() (index uint64, data []byte, err error)

// InstallFunc replaces the state machine with a snapshot's payload.
type InstallFunc func(index uint64, data []byte) error

// Transport is the shared multi-group message sink (spec §7.1). The
// implementation batches across groups on a node.
type Transport interface {
	Send(msgs []*raftpb.Message)
}

// GroupConfig carries the bootstrap parameters of one group.
type GroupConfig struct {
	PartitionID uint64
	Self        uint64 // this node's raft ID within the group
	Peers       []raft.Peer
	Apply       ApplyFunc
	Transport   Transport
	TickMS      int // 100ms default

	// Applied is the index the state machine has already applied. It comes
	// from the STATE MACHINE, not from the log: the applied index recorded in
	// the Raft store is written after Apply returns but before the data store
	// has necessarily synced, so it is an upper bound used for log truncation,
	// not the recovery authority. A caller that knows better (internal/cluster
	// reads its own applied index back out of kvdb) sets this and wins.
	Applied uint64

	// Volatile says the state machine keeps nothing across a restart, so
	// that Applied is taken as given: 0 is "nothing", and the group starts
	// from its snapshot and replays its log. Otherwise an Applied of 0 is
	// "unknown", and the Raft store's own record stands in for it.
	Volatile bool

	// AppliedKnown says Applied is the state machine's own durable record,
	// read back on this start, so that 0 is "nothing applied" just as it is
	// for a Volatile state machine. internal/cluster keeps its applied index
	// in kvdb beside the rows, and a kvdb with none has no rows to stand
	// behind any index: it is empty, or was emptied. The Raft store's own
	// record, which survives that, would skip the log or the old-format
	// record the state machine still needs, and leave it empty for good.
	AppliedKnown bool

	// NoProposalForwarding refuses a proposal on a node that does not lead
	// with raft.ErrProposalDropped, instead of passing it to the leader.
	NoProposalForwarding bool

	// Storage is the group's durable log. Nil means NewMemStorage(): a
	// volatile group, for tests and single-node runs.
	Storage Storage

	// Snapshot and Install are the state machine's half of snapshotting,
	// for a state machine small enough to dump whole in memory every
	// SnapshotEntries. PD's group depends on it: keep it while PD does. A
	// partition copies itself on demand instead; see OpenSnapshot. Neither set disables snapshots, and the log then
	// grows without bound once a follower falls behind — which is a
	// legitimate choice for a single-voter group that can never have one.
	Snapshot SnapshotFunc
	Install  InstallFunc

	// OpenSnapshot, if set, makes this group build a copy of its state
	// machine on demand, when a follower needs one, instead of dumping it
	// every SnapshotEntries. It is called on the loop goroutine between
	// applied entries, with the last applied index, that entry's term and
	// the ConfState in force at it. It must return quickly, having fixed a
	// consistent read as of index; the copy itself is written by the
	// build's Write, on its own goroutine. With it set, Snapshot is not
	// used, and Install and CheckSnapshot are given the copy's descriptor
	// (or, from an old raftdb record, a legacy dump).
	OpenSnapshot func(index, term uint64, cs *raftpb.ConfState) (SnapshotBuild, error)

	// InstallLegacy, if set, installs an old-format snapshot record -- a
	// whole in-memory dump -- found at startup with the state machine behind
	// it. It runs once: the record is then rewritten as metadata only.
	InstallLegacy InstallFunc

	// CheckSnapshot, if set, refuses a received snapshot Install would
	// refuse -- undecodable, for another partition, from a replica in the
	// other store mode -- and is called BEFORE the snapshot is persisted.
	// A snapshot is persisted before it is installed (see drainReady), and
	// one persisted that can never install would fail every restart: the
	// check keeps it off the disk, so refusing it stops this group and
	// nothing else, as a refused install did before. Install must still
	// refuse what this accepts and it does not; this is a precheck.
	CheckSnapshot func(index uint64, data []byte) error

	// SnapshotEntries is how many applied entries to accumulate past the
	// last snapshot before taking another, with Snapshot. 0 means 8192.
	SnapshotEntries uint64

	// HoldLaggingFor applies to a group that builds copies on demand, while
	// it leads: its log is not truncated past what a follower heard from
	// within this long still needs. 0 means 5 minutes.
	HoldLaggingFor time.Duration

	// ResendAfter is how long ProposeResend waits for a proposal to be
	// applied before it presumes it lost; the wait doubles up to
	// maxResendAfter from there. 0 means 2 seconds: longer than an election
	// takes, so a proposal still on its way is seldom sent twice.
	ResendAfter time.Duration

	// OnConfChange, if set, sees the configuration each applied
	// membership change produces (a clone), and the one an installed
	// snapshot carries. It runs on the apply
	// goroutine after the change is persisted: quick, and no calls back
	// into the group.
	OnConfChange func(*raftpb.ConfState)
}

func (c *GroupConfig) validate() error {
	if c.Self == 0 {
		return errors.New("raftx: GroupConfig.Self must be a non-zero raft ID")
	}
	if c.Apply == nil {
		return errors.New("raftx: GroupConfig.Apply is required")
	}
	// Validated rather than nil-checked at the use site: the Ready pump
	// runs on its own goroutine, so a nil dereference there is a panic the
	// caller cannot recover — it takes the process down.
	if c.Transport == nil {
		return errors.New("raftx: GroupConfig.Transport is required")
	}
	return nil
}

// Group drives one Raft group.
//
// raft.RawNode is NOT goroutine-safe (raft.Node is the concurrent-safe
// wrapper). Rather than lock around it — which would hold a mutex across
// Transport.Send and ApplyFunc — every RawNode call is funnelled onto the
// loop goroutine through reqc, the same design node.go uses. The exported
// methods below submit a closure and wait for its result, so they are safe
// to call from any goroutine while the loop ticks and drains Ready.
type Group struct {
	cfg  GroupConfig
	st   Storage
	rn   *raft.RawNode
	reqc chan request
	tick chan time.Duration
	stop chan struct{}
	done chan struct{}

	stopOnce sync.Once

	seq     atomic.Uint64
	pendMu  sync.Mutex
	pending map[uint64]chan error

	// applied is what the STATE MACHINE has applied, which is not always
	// what the Raft store recorded. See AppliedIndex.
	applied atomic.Uint64
	// installs counts the snapshots this group has installed while
	// running. See Installs.
	installs atomic.Uint64

	readMu  sync.Mutex
	readers map[string]chan uint64

	// waiters are WaitApplied registrations keyed by the index each needs.
	// The apply loop closes every channel whose index the new applied
	// value covers.
	waitMu  sync.Mutex
	waiters map[uint64][]chan struct{}

	// reports are a transport's failed-send reports, waiting for the
	// loop; reportc wakes it. See report.go.
	reportMu sync.Mutex
	reports  []peerReport
	reportc  chan struct{}

	// snapIndex is the index of the newest snapshot in the store, and
	// snapTried what was applied when one was last attempted. Loop
	// goroutine only, once started. See maybeSnapshot.
	snapIndex, snapTried uint64
	// heard is when each follower was last seen active, and pin the log
	// index last handed to Storage.PinLog. Loop goroutine only. See pinLog.
	heard map[uint64]time.Time
	pin   uint64
	// copies are the copies a group with OpenSnapshot builds on demand.
	// Loop goroutine only. See copy.go.
	copies copies

	mu      sync.Mutex
	lead    uint64
	state   *raftpb.ConfState
	confVer uint64
	// confVerAt is the index confVer was reached at: the last conf change
	// counted, or the copy that carried it. A conf change at or below it
	// is one a restart replays, already counted. Loop goroutine only.
	confVerAt uint64
	// provisional mirrors the Storage's mark that confVer is a
	// provisional count; see ConfVerProvisional.
	provisional bool
	// noMembershipLogged: AdoptConfVer has said once why a group with no
	// membership stays provisional. Loop goroutine only.
	noMembershipLogged bool
	failErr            error
}

// request is one unit of work for the loop goroutine.
type request struct {
	fn    func(*raft.RawNode) error
	reply chan error
}

var ErrStopped = errors.New("raftx: group stopped")

// StartGroup creates (or recovers) a group. On first boot, Bootstrap(peers)
// seeds membership; on restart, the Storage must already hold HardState and
// entries, and Peers must be empty so Bootstrap is not called again.
func StartGroup(cfg GroupConfig) (*Group, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.TickMS == 0 {
		cfg.TickMS = 100
	}
	if cfg.SnapshotEntries == 0 {
		cfg.SnapshotEntries = 8192
	}
	if cfg.ResendAfter == 0 {
		cfg.ResendAfter = 2 * time.Second
	}
	if cfg.HoldLaggingFor == 0 {
		cfg.HoldLaggingFor = 5 * time.Minute
	}
	st := cfg.Storage
	if st == nil {
		st = NewMemStorage()
	}
	g := &Group{
		cfg:     cfg,
		st:      st,
		reqc:    make(chan request),
		reportc: make(chan struct{}, 1),
		tick:    make(chan time.Duration, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		pending: map[uint64]chan error{},
		heard:   map[uint64]time.Time{},
		pin:     NoPin,
		copies:  newCopies(),
		readers: map[string]chan uint64{},
		waiters: map[uint64][]chan struct{}{},
	}

	hs, cs, err := st.InitialState()
	if err != nil {
		return nil, fmt.Errorf("raftx: partition %d: read initial state: %w", cfg.PartitionID, err)
	}
	// "Fresh" means this node has never voted and has no membership. Anything
	// else is a restart, and Bootstrap on a restart seeds a second
	// configuration on top of a log that already carries one.
	fresh := raft.IsEmptyHardState(hs) && len(cs.GetVoters()) == 0

	applied := cfg.Applied
	if applied == 0 && !cfg.Volatile && !cfg.AppliedKnown {
		applied = st.Applied()
	}
	if fresh && len(cfg.Peers) > 0 {
		if err := repairInterruptedBootstrap(cfg, st, applied); err != nil {
			return nil, err
		}
	}
	if applied, err = catchUpToSnapshot(cfg, st, applied); err != nil {
		// Stopped, not failed: one partition whose state machine cannot
		// catch up to its log must not keep the node's others down. The
		// group answers every call with this error, as a group the Ready
		// pump stopped does, and is logged the same way. raft is not
		// started: it refuses a state machine below its first index.
		log.Printf("raftx: partition %d STOPPED and will not recover: %v", cfg.PartitionID, err)
		g.failErr = err
		g.state = cs
		close(g.done)
		return g, nil
	}
	// Seed the reported index from the SAME value raft replays from. The
	// store's own copy is an upper bound that a crash can leave above the
	// state machine, and AppliedIndex is what read barriers poll.
	g.applied.Store(applied)
	if cfg.OpenSnapshot != nil {
		g.copies.replayed = st.Applied()
		// The membership persisted is that of the last conf change the
		// store applied, which the replay above reaches before any copy.
		if _, cs, err := st.InitialState(); err == nil {
			g.copies.cs = cloneConfState(cs)
		}
	}
	g.snapIndex, _ = st.SnapshotInfo()
	g.confVer, g.confVerAt = startConfVer(st, g.snapIndex)
	// A group with membership and no ConfVer saved or carried was written
	// before the ConfVer was kept: what it counts from here is a guess, and
	// stays marked as one across restarts until something exact replaces it.
	// A fresh group has nothing to have saved: its count starts here.
	g.provisional = st.ConfVerProvisional()
	if !g.provisional && !fresh && g.confVerAt == 0 {
		if err := st.SetConfVerProvisional(true); err != nil {
			return nil, fmt.Errorf("raftx: partition %d: mark its conf_ver provisional: %w", cfg.PartitionID, err)
		}
		g.provisional = true
	}

	rc := &raft.Config{
		ID:              cfg.Self,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         sendable{Storage: st, g: g},
		Applied:         applied,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		PreVote:         true, // avoid disruptive elections after netsplit
		CheckQuorum:     true,

		DisableProposalForwarding: cfg.NoProposalForwarding,
	}
	rn, err := raft.NewRawNode(rc)
	if err != nil {
		return nil, err
	}
	g.rn = rn
	if fresh && len(cfg.Peers) > 0 {
		if err := rn.Bootstrap(cfg.Peers); err != nil {
			return nil, err
		}
	}
	if !fresh {
		// So ConfState() answers correctly before the first conf change of
		// this process reaches the apply loop.
		g.state = cs
	}
	if rt, ok := cfg.Transport.(ReportingTransport); ok {
		rt.SetReporter(g)
	}
	go g.loop()
	return g, nil
}

// startConfVer is the ConfVer a group starts from: the one persisted with
// its ConfState, or the one its snapshot carries, if that is newer. The
// snapshot's is newer after a kill between persisting a copy and recording
// the ConfVer it carried; drainReady records it right after the install.
//
// A store written before the ConfVer was kept has none, and its group
// counts from 0 the conf changes it replays, as it always has. So does a
// group whose newest snapshot carries none: an old copy's descriptor, or
// a whole dump. Any group's snapshot is looked at, not only one that
// builds copies: whichever installed a stamped copy restores its count.
func startConfVer(st Storage, snapIndex uint64) (confVer, at uint64) {
	confVer, at = st.ConfVer()
	if snapIndex <= at {
		return confVer, at
	}
	snap, err := st.Snapshot()
	if err != nil {
		return confVer, at
	}
	if v, ok := carriedConfVer(snap.GetData()); ok {
		return v, snap.GetMetadata().GetIndex()
	}
	return confVer, at
}

// repairInterruptedBootstrap empties a log a bootstrap left without its
// hard state, so the bootstrap can run again.
//
// An empty hard state, no membership and entries is what a binary that
// persisted a Ready's entries and hard state as two writes left when killed
// between them on a bootstrap. raft refuses to bootstrap over it ("can't
// bootstrap a nonempty Storage"), on every restart.
//
// Discarding those entries is safe because nothing in them was ever
// promised to anyone. A Ready's messages are sent only after its entries
// AND hard state are persisted, so with no hard state on disk no message
// acknowledging an entry, and no vote, left this node from any Ready that
// wrote one; committed entries are applied after the same writes, so the
// state machine has seen none of them either (applied is 0, checked). With
// no truncation point there was no snapshot. The node is, to everyone
// else, one that never started -- which is the state it is put back in.
func repairInterruptedBootstrap(cfg GroupConfig, st Storage, applied uint64) error {
	last, err := st.LastIndex()
	if err != nil {
		return err
	}
	if last == 0 {
		return nil
	}
	first, err := st.FirstIndex()
	if err != nil {
		return err
	}
	if first != 1 || applied != 0 {
		return fmt.Errorf("raftx: partition %d: log holds entries up to %d with no hard state "+
			"and no membership, but it was truncated at %d or applied to %d; not an interrupted "+
			"bootstrap, and not repaired", cfg.PartitionID, last, first-1, applied)
	}
	if err := st.ResetLog(); err != nil {
		return fmt.Errorf("raftx: partition %d: discard an interrupted bootstrap: %w", cfg.PartitionID, err)
	}
	return nil
}

// catchUpToSnapshot re-installs the persisted snapshot when the state
// machine is behind it, and returns the applied index raft starts from.
//
// drainReady persists a snapshot before installing it, so a kill between
// the two leaves the log truncated at N with the state machine still below
// N. raft cannot replay what was truncated, and refuses to start applied
// below its first index; the snapshot on disk is what the state machine is
// missing.
//
// The record holds a copy's descriptor, or, written before copies were
// built on demand, a whole dump. A dump is installed with InstallLegacy
// when there is one, and the record is then emptied: it is never sent, and
// never needed again. A record with nothing in it, or none, cannot catch
// the state machine up, and the group does not start. Nothing is discarded
// to make it start -- not the log, not the hard state -- since a replica
// that forgets what it acknowledged can undo a commit.
func catchUpToSnapshot(cfg GroupConfig, st Storage, applied uint64) (uint64, error) {
	first, err := st.FirstIndex()
	if err != nil {
		return 0, err
	}
	if applied >= first-1 {
		return applied, nil
	}
	gap := fmt.Sprintf("applied %d is below the log's first index %d, and the gap [%d, %d]",
		applied, first, applied+1, first-1)
	snap, err := st.Snapshot()
	if errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
		snap, err = nil, nil // no record
	}
	if err != nil {
		return 0, fmt.Errorf("raftx: partition %d: %s cannot be read from the snapshot: %w", cfg.PartitionID, gap, err)
	}
	idx := snap.GetMetadata().GetIndex()
	if raft.IsEmptySnap(snap) || idx < first-1 {
		return 0, fmt.Errorf("raftx: partition %d: %s is covered by no snapshot", cfg.PartitionID, gap)
	}
	data := snap.GetData()
	switch {
	case cfg.Install == nil && cfg.InstallLegacy == nil:
		// A group that does not snapshot has no state machine to catch up.
	case snapfile.IsDescriptor(data) || len(data) > 0 && cfg.InstallLegacy == nil:
		if cfg.Install == nil {
			return 0, fmt.Errorf("raftx: partition %d: %s needs the snapshot at %d, and nothing installs one",
				cfg.PartitionID, gap, idx)
		}
		if err := cfg.Install(idx, data); err != nil {
			return 0, fmt.Errorf("raftx: partition %d: re-install snapshot at %d: %w",
				cfg.PartitionID, idx, err)
		}
	case len(data) > 0:
		if err := cfg.InstallLegacy(idx, data); err != nil {
			return 0, fmt.Errorf("raftx: partition %d: install the old-format snapshot at %d: %w",
				cfg.PartitionID, idx, err)
		}
		// Not fatal: the state machine has it, and a record left whole is
		// installed again only if the state machine falls behind it again.
		if err := st.SetSnapshotData(nil); err != nil {
			log.Printf("raftx: partition %d: empty the old-format snapshot at %d: %v",
				cfg.PartitionID, idx, err)
		}
	default:
		return 0, fmt.Errorf("raftx: partition %d: %s is covered by a snapshot at %d with no copy to install",
			cfg.PartitionID, gap, idx)
	}
	return idx, nil
}

// do runs fn on the loop goroutine and returns its result.
func (g *Group) do(fn func(*raft.RawNode) error) error {
	return g.doCtx(context.Background(), fn)
}

// doCtx is do, for a caller that may stop waiting. fn may still run after
// ctx ends.
func (g *Group) doCtx(ctx context.Context, fn func(*raft.RawNode) error) error {
	req := request{fn: fn, reply: make(chan error, 1)}
	select {
	case <-g.done:
		return g.stoppedErr()
	case <-ctx.Done():
		return ctx.Err()
	case g.reqc <- req:
	}
	return g.awaitReply(ctx, req.reply)
}

// awaitReply waits for the answer to a request the loop has taken.
//
// The loop answers before it can stop, so once it has stopped the answer
// is there, and it is fn's own result that is returned. A select over both
// picks either at random, and a request whose fn ran -- a Step of a
// snapshot the state machine then refuses, which stops the group -- was
// reported as the stop it caused: the caller took its delivered message
// for a failed one.
func (g *Group) awaitReply(ctx context.Context, reply <-chan error) error {
	select {
	case <-g.done:
		select {
		case err := <-reply:
			return err
		default:
			return g.stoppedErr()
		}
	case <-ctx.Done():
		return ctx.Err()
	case err := <-reply:
		return err
	}
}

// propose envelopes data and hands it to raft. seq 0 means no acknowledgement
// is expected.
func (g *Group) propose(ctx context.Context, seq uint64, data []byte) error {
	env := encodeProposal(g.cfg.Self, seq, data)
	return g.doCtx(ctx, func(rn *raft.RawNode) error { return rn.Propose(env) })
}

// Propose replicates data through the group without waiting for it to commit
// (leader-only; raft enforces). It returns once raft has ACCEPTED the
// proposal, which is not the same as the write having happened — use
// ProposeWait when the answer has to mean something to a client.
func (g *Group) Propose(data []byte) error { return g.propose(context.Background(), 0, data) }

// ProposeWait replicates data and returns once THIS node has applied it.
//
// The returned error is the state machine's own, so a deterministic rejection
// reaches the caller instead of being swallowed by the apply loop.
//
// A proposal can be lost without any error: a leader that loses an election
// discards what it accepted but never committed, and a follower's forward to
// a leader that just died goes nowhere. There is no notification for that,
// so ctx is the only thing that ends this wait. ProposeResend is for a
// caller that wants the proposal sent again.
func (g *Group) ProposeWait(ctx context.Context, data []byte) error {
	return g.ProposeResend(ctx, data, false, nil)
}

// maxResendAfter bounds how long ProposeResend waits between copies.
const maxResendAfter = 10 * time.Second

// ProposeResend is ProposeWait with each attempt bounded. A proposal not
// applied here within GroupConfig.ResendAfter is presumed lost: onSlow, if
// set, is called once, and if resend is set the same bytes are proposed
// again, and again with the wait doubling, until ctx ends.
//
// The presumption can be wrong, so a resent command can be applied TWICE.
// The caller asks for it only for a command that is harmless so: one the
// state machine refuses the second time, or one that writes what the first
// wrote. The copies are one proposal to the waiter, which is answered by
// whichever is applied first; what the state machine makes of a later one
// is seen by nobody.
//
// The first attempt's refusal by raft (ErrProposalDropped: no leader to
// take it) is returned at once, nothing having been proposed. A resend's
// refusal is not the proposal's: an earlier copy may be on its way.
func (g *Group) ProposeResend(ctx context.Context, data []byte, resend bool, onSlow func()) error {
	if ctx == nil {
		return errors.New("raftx: proposing with a wait requires a context")
	}
	seq := g.seq.Add(1)
	ch := make(chan error, 1)
	g.pendMu.Lock()
	g.pending[seq] = ch
	g.pendMu.Unlock()
	defer func() {
		g.pendMu.Lock()
		delete(g.pending, seq)
		g.pendMu.Unlock()
	}()

	if err := g.propose(ctx, seq, data); err != nil {
		return err
	}
	bound := g.cfg.ResendAfter
	for {
		t := time.NewTimer(bound)
		select {
		case err := <-ch:
			t.Stop()
			return err
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-g.done:
			t.Stop()
			return g.stoppedErr()
		case <-t.C:
		}
		if onSlow != nil {
			onSlow()
			onSlow = nil
		}
		if resend {
			// Any error but a stopped group or an ended ctx, which the
			// select above reports, is a dropped copy: wait and go again.
			_ = g.propose(ctx, seq, data)
		}
		bound = min(2*bound, maxResendAfter)
	}
}

// Installs is how many snapshots this group has installed since it started.
// A snapshot moves the state machine past entries it never applied one by
// one, so a proposer whose wait spanned one may have had its proposal
// applied without an answer.
func (g *Group) Installs() uint64 { return g.installs.Load() }

// ack delivers an apply result to a waiting proposer, if there is one. The
// channel is buffered, so this never blocks the loop goroutine even when the
// waiter has already given up and gone.
func (g *Group) ack(seq uint64, err error) {
	g.pendMu.Lock()
	ch, ok := g.pending[seq]
	delete(g.pending, seq)
	g.pendMu.Unlock()
	if ok {
		ch <- err
	}
}

// ProposeConfChange replicates a membership change. Both the v1 ConfChange
// and the v2 joint-consensus form satisfy raftpb.ConfChangeI.
func (g *Group) ProposeConfChange(cc raftpb.ConfChangeI) error {
	return g.do(func(rn *raft.RawNode) error { return rn.ProposeConfChange(cc) })
}

// TransferLeader asks raft to move leadership to target.
//
// It is a request, not a command: raft only transfers to a peer whose log
// has caught up, and silently declines otherwise. That is the correct
// behaviour — a transfer to a lagging peer would stall every write on the
// partition until it caught up.
func (g *Group) TransferLeader(target uint64) error {
	return g.do(func(rn *raft.RawNode) error {
		rn.TransferLeader(target)
		return nil
	})
}

// Step feeds an incoming message from a peer (transport entry point).
func (g *Group) Step(m *raftpb.Message) error {
	return g.do(func(rn *raft.RawNode) error {
		if err := rn.Step(m); err != nil {
			return err
		}
		if m.GetType() == raftpb.MsgAppResp && !m.GetReject() {
			reportAppliedSnapshot(rn, m.GetFrom())
		}
		return nil
	})
}

// reportAppliedSnapshot tells raft that a follower it sent a snapshot to has
// installed it, once the follower's acknowledgement shows it.
//
// raft keeps a follower in StateSnapshot -- sending it nothing -- until the
// application calls ReportSnapshot, or until the follower acknowledges an
// index from which the log can still catch it up. Nothing here called
// ReportSnapshot, so a follower whose snapshot was overtaken by the
// leader's next compaction while it was being installed acknowledged an
// index the log no longer held and was never sent anything again: it stayed
// at that snapshot forever, and every write proposed through it timed out
// waiting for its own apply (found by the M4-6b continual-training gate as
// a writer hung for its whole budget after a restart). Reporting the
// install moves the follower to probing, whose first append finds the log
// compacted and sends a newer snapshot.
func reportAppliedSnapshot(rn *raft.RawNode, from uint64) {
	installed := false
	rn.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
		if id == from && pr.State == tracker.StateSnapshot && pr.Match >= pr.PendingSnapshot {
			installed = true
		}
	})
	if installed {
		rn.ReportSnapshot(from, raft.SnapshotFinish)
	}
}

// ReadIndex issues a linearizable read barrier (spec §7.4 follower reads);
// completion arrives as a ReadState in a subsequent Ready, after which the
// local applied index is >= the leader's commit index.
//
// The error is the loop submission, not the barrier result: a stopped group
// cannot even issue the request, and the caller must not mistake "never
// sent" for "barrier pending". See ReadIndexWait for the wait side.
func (g *Group) ReadIndex(rctx []byte) error {
	return g.do(func(rn *raft.RawNode) error { rn.ReadIndex(rctx); return nil })
}

// ReadIndexWait issues a linearizable read barrier and returns the index the
// leader had committed when it answered (spec §7.4).
//
// The caller is NOT yet allowed to read: the contract is that a read is
// linearizable once the local applied index has reached the returned index.
// Waiting for that is the state machine's job — internal/cluster owns the
// applied-state reader — so this returns the index and stops there.
//
// A barrier can go unanswered without an error: raft drops read requests when
// there is no leader, and a leader that loses quorum under CheckQuorum stops
// answering. ctx is what ends the wait.
func (g *Group) ReadIndexWait(ctx context.Context) (uint64, error) {
	if ctx == nil {
		return 0, errors.New("raftx: ReadIndexWait requires a context")
	}
	// The same counter proposals use, so a read barrier and a proposal can
	// never collide on a key. raft echoes rctx back verbatim, so the bytes
	// themselves are the map key.
	rctx := encodeReadCtx(g.cfg.Self, g.seq.Add(1))
	ch := make(chan uint64, 1)
	key := string(rctx)

	g.readMu.Lock()
	g.readers[key] = ch
	g.readMu.Unlock()
	defer func() {
		g.readMu.Lock()
		delete(g.readers, key)
		g.readMu.Unlock()
	}()

	// Registered before the request is issued: drainReady runs immediately
	// after do() hands the closure to the loop, so a barrier registered
	// afterwards can miss its own ReadState.
	if err := g.doCtx(ctx, func(rn *raft.RawNode) error { rn.ReadIndex(rctx); return nil }); err != nil {
		return 0, err
	}
	select {
	case idx := <-ch:
		return idx, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.done:
		return 0, g.stoppedErr()
	}
}

// WaitApplied blocks until this group's state machine has applied idx.
//
// ReadIndexWait establishes WHICH index a read must see; this is what
// makes that answer actionable. Without it a caller holds a barrier index
// and no way to honour it, which is why cluster reads were served at
// whatever index the local replica happened to be at rather than behind
// the barrier they had just computed.
func (g *Group) WaitApplied(ctx context.Context, idx uint64) error {
	if ctx == nil {
		return errors.New("raftx: WaitApplied requires a context")
	}
	// A lock-free fast path for the common case. It is not the guard --
	// removing it alone changes nothing, because the check under the lock
	// below catches the same case.
	if g.applied.Load() >= idx {
		return nil
	}

	ch := make(chan struct{})
	g.waitMu.Lock()
	// THIS is the guard, and it must stay under the lock. The apply loop
	// may already have passed idx, and on an idle group nothing
	// broadcasts again -- a waiter that registered anyway would block
	// until its context expired, waiting for data it already had.
	// Checking outside the lock instead leaves the same window open
	// between the check and the registration.
	if g.applied.Load() >= idx {
		g.waitMu.Unlock()
		return nil
	}
	g.waiters[idx] = append(g.waiters[idx], ch)
	g.waitMu.Unlock()

	defer g.dropWaiter(idx, ch)

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return g.stoppedErr()
	}
}

// dropWaiter deregisters ch. A cancelled waiter left registered is a slow
// leak on a read-heavy replica, which is where this call belongs.
func (g *Group) dropWaiter(idx uint64, ch chan struct{}) {
	g.waitMu.Lock()
	defer g.waitMu.Unlock()
	w, ok := g.waiters[idx]
	if !ok {
		return // already woken
	}
	for i, c := range w {
		if c == ch {
			g.waiters[idx] = append(w[:i], w[i+1:]...)
			break
		}
	}
	if len(g.waiters[idx]) == 0 {
		delete(g.waiters, idx)
	}
}

// wakeApplied releases every waiter whose index applied now covers.
//
// It must be called from EVERY site that stores a new applied index. A
// snapshot moves the state machine wholesale, so missing that one leaves
// a replica caught up by snapshot with barriers waiting on an index no
// entry is ever going to carry.
func (g *Group) wakeApplied(applied uint64) {
	g.waitMu.Lock()
	defer g.waitMu.Unlock()
	for idx, chans := range g.waiters {
		if idx > applied {
			continue
		}
		for _, ch := range chans {
			close(ch)
		}
		delete(g.waiters, idx)
	}
}

// wakeReaders delivers a ReadState to whoever is waiting on it. Unmatched
// contexts are normal: a caller that timed out has already deregistered, and
// the fire-and-forget ReadIndex above registers nothing at all.
func (g *Group) wakeReaders(states []raft.ReadState) {
	if len(states) == 0 {
		return
	}
	g.readMu.Lock()
	defer g.readMu.Unlock()
	for _, rs := range states {
		key := string(rs.RequestCtx)
		if ch, ok := g.readers[key]; ok {
			delete(g.readers, key)
			ch <- rs.Index // buffered; never blocks the loop
		}
	}
}

// Campaign asks this node to become leader (single-node groups must call
// this once after bootstrap to self-elect).
func (g *Group) Campaign() error {
	return g.do(func(rn *raft.RawNode) error { return rn.Campaign() })
}

// SetTickInterval changes the election/heartbeat tick period. Ready is
// drained on every proposal regardless, so this only affects raft timers.
func (g *Group) SetTickInterval(d time.Duration) {
	if d <= 0 {
		return
	}
	select {
	case g.tick <- d:
	case <-g.done:
	}
}

func (g *Group) loop() {
	defer close(g.done)
	defer g.stopCopies()
	t := time.NewTicker(time.Duration(g.cfg.TickMS) * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case d := <-g.tick:
			t.Reset(d)
			continue
		case <-t.C:
			g.rn.Tick()
			g.pinLog()
		case req := <-g.reqc:
			req.reply <- req.fn(g.rn)
		case <-g.reportc:
			g.applyReports()
		case r := <-g.copies.builtc:
			g.copyBuilt(r)
		}
		// Drain after every tick AND every request: waiting for the next
		// tick to persist a proposal's entries puts a TickMS-sized floor
		// under write latency that has nothing to do with the network.
		if err := g.drainReady(); err != nil {
			// The group cannot continue. Stopping — rather than logging and
			// looping — is the point: raft's safety argument assumes a node
			// that cannot persist also stops talking.
			//
			// But it is LOGGED as well as recorded. A stopped group is
			// otherwise completely silent: the process stays up, the port
			// stays open, connections stay established, and the only symptom
			// is that this partition answers nothing ever again. Three PD
			// replicas died this way within the same instant and left no
			// trace at all — the cluster ran on for an hour with no
			// timestamp oracle, and the failure surfaced a layer away as
			// workers unable to begin a transaction.
			log.Printf("raftx: partition %d STOPPED and will not recover: %v",
				g.cfg.PartitionID, err)
			g.mu.Lock()
			g.failErr = err
			g.mu.Unlock()
			return
		}
		// Between Readys every entry handed out is applied: the point a
		// copy is opened at.
		g.maybeOpenCopy()
	}
}

// Err reports the storage failure that stopped the group, or nil when it is
// running or was stopped by Stop.
func (g *Group) Err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failErr
}

// stoppedErr is what a blocked caller gets when the loop is gone: the
// underlying failure if there was one, so a caller is not told "stopped" when
// the truth is "the disk failed".
func (g *Group) stoppedErr() error {
	if err := g.Err(); err != nil {
		return err
	}
	return ErrStopped
}

// drainReady is the canonical raft Ready pump:
// snapshot -> persist -> send -> apply committed -> readstates -> advance.
func (g *Group) drainReady() error {
	for g.rn.HasReady() {
		rd := g.rn.Ready()

		// 1. Persist the snapshot, entries and hard state in ONE write (see
		//    Storage.Save: a kill between any two of them can be
		//    permanent), then install the snapshot into the state machine.
		//
		//    Persisted first, installed second. A kill between the two
		//    leaves a truncation point the state machine has not reached,
		//    and StartGroup re-installs the persisted snapshot for exactly
		//    that case. The reverse order leaves a state machine AHEAD of
		//    the log's commit, which raft refuses on restart -- it panics
		//    on an applied index above the committed one.
		var snap *raftpb.Snapshot
		if !raft.IsEmptySnap(rd.Snapshot) {
			snap = rd.Snapshot
		}
		var hs *raftpb.HardState
		if !raft.IsEmptyHardState(rd.HardState) {
			hs = rd.HardState
		}
		if snap != nil && g.cfg.CheckSnapshot != nil {
			idx := snap.GetMetadata().GetIndex()
			if err := g.cfg.CheckSnapshot(idx, snap.GetData()); err != nil {
				return fmt.Errorf("raftx: partition %d: refuse snapshot at %d: %w",
					g.cfg.PartitionID, idx, err)
			}
		}
		if snap != nil || hs != nil || len(rd.Entries) > 0 {
			if err := g.st.Save(snap, hs, rd.Entries); err != nil {
				return fmt.Errorf("raftx: partition %d: persist ready (snapshot %v, %d entries): %w",
					g.cfg.PartitionID, snap != nil, len(rd.Entries), err)
			}
		}
		if snap != nil {
			idx := snap.GetMetadata().GetIndex()
			if g.cfg.Install != nil {
				if err := g.cfg.Install(idx, snap.GetData()); err != nil {
					return fmt.Errorf("raftx: partition %d: install snapshot at %d: %w",
						g.cfg.PartitionID, idx, err)
				}
			}
			g.installs.Add(1)
			g.snapIndex = idx
			cs := snap.GetMetadata().GetConfState()
			g.copies.cs = cloneConfState(cs)
			// The snapshot carries the membership as of its index, and the
			// conf changes before it are never applied here: without this a
			// replica filled by a copy -- an empty learner, always -- would
			// report no membership until the next conf change. raft has
			// already switched to it (restore); Save persisted it.
			// And the ConfVer at its index, if it carries one: exact, so it
			// clears a provisional mark. One that does not -- an old copy,
			// a whole dump, or a copy from a leader whose own count is
			// provisional -- leaves the count as it was, short of the conf
			// changes the copy covers, so it is marked provisional. The
			// mark goes first: killed before the count is recorded, a
			// restart takes the count from the snapshot, which is saved.
			confVer, carried := carriedConfVer(snap.GetData())
			if g.ConfVerProvisional() == carried {
				if err := g.st.SetConfVerProvisional(!carried); err != nil {
					return fmt.Errorf("raftx: partition %d: mark the conf version of the snapshot at %d: %w",
						g.cfg.PartitionID, idx, err)
				}
			}
			if carried {
				if err := g.st.SetConfState(cloneConfState(cs), confVer, idx); err != nil {
					return fmt.Errorf("raftx: partition %d: persist the conf version of the snapshot at %d: %w",
						g.cfg.PartitionID, idx, err)
				}
				g.confVerAt = idx
			}
			g.mu.Lock()
			g.state = cloneConfState(cs)
			if carried {
				g.confVer = confVer
			}
			g.provisional = !carried
			g.mu.Unlock()
			if fn := g.cfg.OnConfChange; fn != nil {
				fn(cloneConfState(cs))
			}
			// A snapshot moves the state machine wholesale. Without this a
			// follower caught up by one would report the index it had
			// before, and every read barrier on it would wait for an index
			// no entry is ever going to carry.
			if idx > g.applied.Load() {
				g.applied.Store(idx)
				g.wakeApplied(idx)
			}
		}

		// 2. Ship messages, and only now: a message that acknowledges an
		//    entry this node has not persisted is a promise it cannot keep
		//    across a restart.
		if len(rd.Messages) > 0 {
			if msgs := g.copiesSent(rd.Messages); len(msgs) > 0 {
				g.cfg.Transport.Send(msgs)
			}
		}

		// 3. Apply committed entries.
		//
		//    An apply error is one of two things, and they are not
		//    interchangeable. A REJECTION — marked by the state machine with
		//    Reject — is reached identically on every replica from the same
		//    bytes; that is data, and it goes back to the proposer. Anything
		//    else was seen only here, so acking it would report a decision
		//    the cluster never made while this replica quietly diverged. It
		//    stops the group instead.
		var lastApplied uint64
		for _, e := range rd.CommittedEntries {
			switch e.GetType() {
			case raftpb.EntryNormal:
				// raft appends an empty entry when a leader is elected; it
				// carries no envelope and nothing to apply.
				if len(e.GetData()) > 0 {
					proposer, seq, payload, err := decodeProposal(e.GetData())
					if err != nil {
						// Same reasoning as an undecodable conf change: this
						// is not an entry any build of this package wrote.
						panic(fmt.Sprintf("raftx: partition %d: undecodable proposal at index %d: %v",
							g.cfg.PartitionID, e.GetIndex(), err))
					}
					var aerr error
					if len(payload) > 0 {
						aerr = g.cfg.Apply(e.GetIndex(), payload)
					}
					if aerr != nil && !IsRejection(aerr) {
						// Not a verdict: this replica could not apply an entry
						// the others did. Waiters learn through stoppedErr,
						// which reports this rather than a bare "stopped".
						return fmt.Errorf("raftx: partition %d: apply index %d: %w",
							g.cfg.PartitionID, e.GetIndex(), aerr)
					}
					// Only this node's own proposals have waiters here; every
					// replica applies the entry, but only the proposer has a
					// caller blocked on it.
					if seq != 0 && proposer == g.cfg.Self {
						g.ack(seq, aerr)
					}
				}
			case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
				if err := g.applyConfChange(e); err != nil {
					return err
				}
			}
			lastApplied = e.GetIndex()
		}
		// Recorded once per Ready, not once per entry: it is a single 8-byte
		// key in a SyncWrites store, and per-entry it would add a disk sync
		// to every applied command.
		if lastApplied > 0 {
			if err := g.st.SetApplied(lastApplied); err != nil {
				return fmt.Errorf("raftx: partition %d: persist applied index %d: %w",
					g.cfg.PartitionID, lastApplied, err)
			}
			// After Apply and after the store, so a barrier that observes
			// this has the data behind it.
			g.applied.Store(lastApplied)
			g.wakeApplied(lastApplied)
		}

		if err := g.maybeSnapshot(); err != nil {
			return err
		}

		// 4. ReadStates answer outstanding ReadIndex barriers.
		g.wakeReaders(rd.ReadStates)

		// No raft call between the g.applied stores above and this
		// Advance: sendable.FirstIndex floors on g.applied, which in that
		// window runs ahead of the applied index raft holds until Advance.
		g.rn.Advance(rd)
	}
	if lead := g.rn.BasicStatus().Lead; lead != g.LeaderID() {
		g.mu.Lock()
		g.lead = lead
		g.mu.Unlock()
		g.pinLog() // a new leader pins before its next tick
	}
	return nil
}

// maybeSnapshot takes a snapshot once enough has been applied past the last
// one, and compacts the log behind it.
//
// This is what makes truncation survivable: raftdb's GC loop, like the
// compaction here, discards nothing the newest snapshot does not cover, so
// a follower the log no longer reaches can always be sent one. And it is
// what bounds the log, on an idle group as on a busy one: the count is from
// the last snapshot, so every group takes one in the end.
//
// A log already truncated past its newest snapshot -- the GC loop used to
// cut a slow group's without one -- gets a snapshot at once. Until it has
// one, a follower behind the truncation is stuck.
//
// It is PD's path (GroupConfig.Snapshot). A group that builds copies on
// demand (OpenSnapshot) takes none: its log is truncated as it applies,
// and a follower behind it is sent a copy.
func (g *Group) maybeSnapshot() error {
	if g.cfg.Snapshot == nil || g.cfg.OpenSnapshot != nil {
		return nil
	}
	first, err := g.st.FirstIndex()
	if err != nil {
		return err
	}
	applied := g.applied.Load()
	uncovered := g.snapIndex+1 < first && g.snapTried == 0
	// Counted from the last attempt too: one that came to nothing costs a
	// dump of the whole state machine, and is not repeated every Ready.
	if !uncovered && applied < max(g.snapIndex, g.snapTried)+g.cfg.SnapshotEntries {
		return nil
	}
	g.snapTried = applied

	index, data, err := g.cfg.Snapshot()
	if err != nil {
		return fmt.Errorf("raftx: partition %d: generate snapshot: %w", g.cfg.PartitionID, err)
	}
	// A zero index with no payload means "nothing to snapshot" (e.g. an
	// empty partition whose applied entries are all raft-internal). That is
	// a no-op, not a failure: returning an error here stops the group and
	// wedges a healthy empty partition forever.
	if index == 0 || len(data) == 0 {
		return nil
	}
	// The state machine may be behind what raft has applied; snapshotting
	// past what it actually holds would claim durability it does not have.
	// Below what the log was truncated to, its snapshot helps nobody.
	if index+1 < first {
		return nil
	}
	_, cs, err := g.st.InitialState()
	if err != nil {
		return err
	}
	if _, err := g.st.CreateSnapshot(index, cs, data); err != nil {
		if !errors.Is(err, raft.ErrSnapOutOfDate) { // another pass already covered this index
			// Not fatal: a dump not recorded loses nothing but the
			// truncation it would have allowed.
			log.Printf("raftx: partition %d: record snapshot at %d (%d bytes): %v; the log is kept",
				g.cfg.PartitionID, index, len(data), err)
		}
		return nil
	}
	g.snapIndex = index
	// Short of the snapshot, so that a follower a little behind catches up
	// from the log instead of being sent the whole state machine.
	keep := g.cfg.SnapshotEntries / 8
	if index < first+keep {
		return nil
	}
	if err := g.st.Compact(index - keep); err != nil && !errors.Is(err, raft.ErrCompacted) {
		return fmt.Errorf("raftx: partition %d: compact to %d: %w",
			g.cfg.PartitionID, index-keep, err)
	}
	return nil
}

// NoPin is the Storage.PinLog value that pins nothing.
const NoPin = ^uint64(0)

// pinLog keeps the log of a group that builds copies on demand from being
// truncated past what its active followers still need.
//
// Its log is truncated as it applies, without a snapshot to cover it, and
// a follower behind it costs a copy of the whole state machine; a
// follower that is merely slow -- a loaded disk, a slow network, a GC
// pause -- falls more than the GC's window behind under ordinary load. So
// while this node leads, the log is pinned at the lowest match of the
// followers heard from within HoldLaggingFor. One heard from longer ago is
// presumed gone and pins nothing: the log is bounded by time, not only by
// the slowest replica. One already behind the log's start pins nothing
// either. Followers pin nothing; only the leader knows who is
// behind.
//
// It also pins at every copy in flight (copyPin). A follower a copy was
// sent to is pinned by that copy, not by the hold: its Match is from before
// the copy until it acknowledges it.
func (g *Group) pinLog() {
	pin := NoPin
	leading := g.rn.BasicStatus().RaftState == raft.StateLeader
	now := time.Now()
	if g.cfg.OpenSnapshot != nil {
		if leading {
			pin = g.copyPin(now)
		} else {
			g.copiesNotLeading()
		}
	}
	if leading && g.cfg.OpenSnapshot != nil {
		first, err := g.raftFirstIndex()
		if err != nil {
			first = 0 // pin as though nobody were stranded
		}
		seen := map[uint64]bool{}
		g.rn.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
			seen[id] = true
			// A follower whose next entry the log no longer holds is
			// stranded already: pinning cannot help it, and it would stop
			// truncation for as long as it answers. Next, not Match: right
			// after an election every Match is 0 and Next is the last index.
			if id == g.cfg.Self || pr.Next < first {
				return
			}
			// raft sets RecentActive on any message from the follower and
			// clears it every election timeout (CheckQuorum).
			// A follower first seen now counts as heard: a new leader has
			// heard from nobody yet, and must not truncate past anyone meanwhile.
			if _, seen := g.heard[id]; pr.RecentActive || !seen {
				g.heard[id] = now
			}
			if a, sent := g.copies.attempts[id]; sent && a.pins(now) {
				return
			}
			if at, ok := g.heard[id]; ok && now.Sub(at) < g.cfg.HoldLaggingFor {
				pin = min(pin, pr.Match)
			}
		})
		// Removed peers: a later one with the same id starts afresh.
		maps.DeleteFunc(g.heard, func(id uint64, _ time.Time) bool { return !seen[id] })
	} else {
		clear(g.heard)
	}
	if pin != g.pin {
		g.pin = pin
		g.st.PinLog(pin)
	}
}

// sendable is the Storage raft reads. It offers raft only a snapshot that
// can be sent and that still covers where the log starts: a follower sent
// one older would ask again forever.
//
// Once the group has applied anything, it also tells raft that the log
// starts at 2 at the earliest: index 1 is presented as compacted. raft
// sends a snapshot only to a follower whose next entry the log no longer
// holds, so a peer at Next 1 -- an empty replica -- is then always sent a
// copy, never the log from its start, whichever replica leads. A copy is
// built at the applied index, at least 1, so it covers where the log
// starts. The floor waits for the first apply: a group restarted with
// nothing applied replays its log from index 1, and raft reads what it
// applies through here. Only a group that builds copies on demand
// (OpenSnapshot) has one: any other has no copy to send instead of the
// log, and a peer at Next 1 would be stranded for good.
type sendable struct {
	Storage
	g *Group
}

// logFloor is the lowest first index raft is shown once anything is
// applied, by a group that builds copies on demand.
const logFloor = 2

// raftFirstIndex is where raft sees the log start (sendable.FirstIndex).
// The leader's judgement of who is stranded behind the log, and so needs a
// copy and holds nothing, must agree with raft's: a follower at Next 1 is
// sent a copy, never the log.
func (g *Group) raftFirstIndex() (uint64, error) {
	return sendable{Storage: g.st, g: g}.FirstIndex()
}

// FirstIndex floors on g.applied, not on raft's own applied index. The
// two differ between a Ready's g.applied store and its Advance, where
// g.applied is ahead: no raft call may happen in that window (see
// drainReady), or raft could see the floor before it has applied index 1.
func (s sendable) FirstIndex() (uint64, error) {
	first, err := s.Storage.FirstIndex()
	if err != nil || s.g.cfg.OpenSnapshot == nil || s.g.applied.Load() == 0 {
		return first, err
	}
	return max(first, logFloor), nil
}

// Term answers raft.ErrCompacted below the term raft may read, the one
// just before FirstIndex, as a truncated log does.
func (s sendable) Term(i uint64) (uint64, error) {
	if first, err := s.FirstIndex(); err == nil && i+1 < first {
		return 0, raft.ErrCompacted
	}
	return s.Storage.Term(i)
}

// Entries answers raft.ErrCompacted for a range starting below FirstIndex.
func (s sendable) Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error) {
	if first, err := s.FirstIndex(); err == nil && lo < first {
		return nil, raft.ErrCompacted
	}
	return s.Storage.Entries(lo, hi, maxSize)
}

func (s sendable) Snapshot() (*raftpb.Snapshot, error) {
	if s.g.cfg.OpenSnapshot != nil {
		return s.g.copySnapshot()
	}
	idx, _ := s.SnapshotInfo()
	if first, err := s.FirstIndex(); err != nil || idx == 0 || idx+1 < first {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	snap, err := s.Storage.Snapshot()
	if err != nil && !errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
		// raft panics on any other error.
		log.Printf("raftx: partition %d: %v", s.g.cfg.PartitionID, err)
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	return snap, err
}

// applyConfChange decodes and applies a membership entry, then persists the
// resulting ConfState. Both encodings must be handled: raft emits
// EntryConfChangeV2 for joint-consensus changes and for anything proposed as
// a ConfChangeV2, and an unhandled entry means ApplyConfChange is never
// called — the group's ConfState then silently diverges from its own log.
func (g *Group) applyConfChange(e *raftpb.Entry) error {
	var (
		cc  raftpb.ConfChangeI
		err error
	)
	if e.GetType() == raftpb.EntryConfChangeV2 {
		var v2 raftpb.ConfChangeV2
		err = unmarshalConfChange(e.GetData(), &v2)
		cc = &v2
	} else {
		var v1 raftpb.ConfChange
		err = unmarshalConfChange(e.GetData(), &v1)
		cc = &v1
	}
	if err != nil {
		// A conf-change entry that will not decode is a corrupt log, not a
		// recoverable condition: applying the rest of the log against the
		// wrong membership is how a split brain starts.
		panic(fmt.Sprintf("raftx: partition %d: undecodable conf change at index %d: %v",
			g.cfg.PartitionID, e.GetIndex(), err))
	}
	st := g.rn.ApplyConfChange(cc)
	// A change at or below confVerAt is one a restart replays: counted
	// already, before the restart or by the copy that covered it.
	confVer, at := g.ConfVer(), g.confVerAt
	if e.GetIndex() > at {
		confVer, at = confVer+1, e.GetIndex()
	}
	// Persisted before it is published: a restart that reads a ConfState the
	// log does not justify is worse than one that reads a stale one, because
	// the stale one is re-derived by replaying the conf-change entry.
	if err := g.st.SetConfState(st, confVer, at); err != nil {
		return fmt.Errorf("raftx: partition %d: persist conf state at index %d: %w",
			g.cfg.PartitionID, e.GetIndex(), err)
	}
	g.copies.cs = cloneConfState(st)
	g.confVerAt = at
	g.mu.Lock()
	g.state = st
	g.confVer = confVer
	g.mu.Unlock()
	if fn := g.cfg.OnConfChange; fn != nil {
		fn(proto.Clone(st).(*raftpb.ConfState))
	}
	return nil
}

// ConfVerProvisional reports whether the group's ConfVer is a provisional
// count: its store was written before the ConfVer was kept, so it counted
// from 0 the conf changes it replayed, or it was filled by a copy that
// carried none. Durable, and not cleared by later conf changes: only
// AdoptConfVer, or a copy that carries an exact count, clears it. While it
// is set the count must not be reported or acted on as the group's epoch,
// and copies built here carry no ConfVer.
func (g *Group) ConfVerProvisional() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.provisional
}

// ErrAdoptLater refuses AdoptConfVer on a replica that cannot yet tell
// which conf changes PD's count holds: it does not lead, or leads without
// having committed an entry in its term, or has committed entries it has
// not applied. The caller tries again later.
var ErrAdoptLater = errors.New("raftx: cannot adopt a conf_ver yet")

// AdoptConfVer replaces a provisional ConfVer with max(v, the group's own
// count), v being the one PD holds for it, and clears the mark; it reports
// whether it did. A group whose ConfVer is not provisional keeps its own:
// never replaced, and never lowered.
//
// Only a leader that has committed an entry in its term and applied
// everything committed adopts. Its log then holds every entry any earlier
// leader committed, and it has applied all of them, so every conf change
// PD's count can hold is at or below its applied index, which is where
// the adopted count is recorded as reached. A follower may be missing a
// conf change PD counted; adopting there, it would count that change
// again when it arrived. Followers keep the mark and adopt when they lead.
//
// v may lag: PD's directory takes a conf_ver from the leader's heartbeat,
// so the value read can be from before this group's last conf changes.
// Adopting it then lets the group's count alias -- two configurations
// carrying one conf_ver, the lagging value and a later one counted up from
// it. That errs toward the weaker removal proof, and so is safe: a
// removal is proven only by PD showing a conf_ver ABOVE a replica's own
// (cluster's checkRemovals), and an aliased count is at most as high as
// the true one, so it can make PD's proof look older, never newer; a
// CREATE_REPLICA checked against a tombstone stamped from it is refused,
// not wrongly taken. Aliasing can delay a drop or an add; it cannot cause
// a wrong one. The max with the group's own count keeps it from going
// backwards.
func (g *Group) AdoptConfVer(v uint64) (bool, error) {
	var adopted bool
	err := g.do(func(rn *raft.RawNode) error {
		g.mu.Lock()
		own, cs, provisional := g.confVer, g.state, g.provisional
		g.mu.Unlock()
		if !provisional {
			return nil
		}
		if cs == nil {
			if !g.noMembershipLogged {
				g.noMembershipLogged = true
				log.Printf("raftx: partition %d: conf_ver %d stays provisional: the group has no membership to "+
					"record an adopted count with", g.cfg.PartitionID, own)
			}
			return nil
		}
		st := rn.BasicStatus()
		commit, applied := st.GetCommit(), g.applied.Load()
		if st.RaftState != raft.StateLeader {
			return fmt.Errorf("%w: partition %d: not the leader", ErrAdoptLater, g.cfg.PartitionID)
		}
		if t, err := g.st.Term(commit); err != nil || t != st.GetTerm() {
			return fmt.Errorf("%w: partition %d: nothing committed in term %d yet", ErrAdoptLater, g.cfg.PartitionID, st.GetTerm())
		}
		if applied != commit {
			return fmt.Errorf("%w: partition %d applied %d of %d", ErrAdoptLater, g.cfg.PartitionID, applied, commit)
		}
		v = max(v, own)
		if err := g.st.SetConfState(cs, v, applied); err != nil {
			return fmt.Errorf("raftx: partition %d: persist adopted conf_ver %d: %w", g.cfg.PartitionID, v, err)
		}
		if err := g.st.SetConfVerProvisional(false); err != nil {
			return fmt.Errorf("raftx: partition %d: clear the provisional conf_ver mark: %w", g.cfg.PartitionID, err)
		}
		g.confVerAt = applied
		g.mu.Lock()
		g.confVer, g.provisional = v, false
		g.mu.Unlock()
		adopted = true
		return nil
	})
	return adopted, err
}

// ConfVer counts the membership changes this group has APPLIED. It is the
// local half of PD's epoch check: an operator carrying a different value was
// computed against a configuration this group has moved past.
//
// A replica filled by a copy takes the count the copy carries, which is its
// leader's at the copy's index, and persists it; a restart resumes it rather
// than counting again the changes it replays.
func (g *Group) ConfVer() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.confVer
}

// Status reports the group's known leader and current term.
//
// The term is what a state machine outside this package uses to detect a
// leadership CHANGE, as opposed to merely being leader — PD's timestamp
// oracle must re-read its persisted watermark on every transition, and
// "LeaderID is still me" cannot distinguish one term from the next.
func (g *Group) Status() (lead, term uint64, err error) {
	var l, t uint64
	err = g.do(func(rn *raft.RawNode) error {
		st := rn.BasicStatus()
		// BasicStatus embeds *pb.HardState, whose scalars are proto2
		// pointers; GetTerm handles the nil case a fresh node has.
		l, t = st.Lead, st.GetTerm()
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return l, t, nil
}

// LearnerProgress reports, on the leader, its commit index and each
// learner's match index: how far each learner's log agrees with the
// leader's. ok is false on a replica that does not lead.
func (g *Group) LearnerProgress() (commit uint64, match map[uint64]uint64, ok bool, err error) {
	err = g.do(func(rn *raft.RawNode) error {
		st := rn.BasicStatus()
		if st.RaftState != raft.StateLeader {
			return nil
		}
		ok, commit = true, st.GetCommit()
		rn.WithProgress(func(id uint64, typ raft.ProgressType, pr tracker.Progress) {
			if typ != raft.ProgressTypeLearner {
				return
			}
			if match == nil {
				match = map[uint64]uint64{}
			}
			match[id] = pr.Match
		})
		return nil
	})
	if err != nil {
		return 0, nil, false, err
	}
	return commit, match, ok, nil
}

// LeaderID returns the current known leader (0 = unknown).
func (g *Group) LeaderID() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lead
}

// AppliedIndex is the RAFT-LOG index this group has applied.
//
// Not the data store's applied index, which cluster.Node reads: that one
// advances only when a data command applies, so it legitimately lags
// whenever the newest committed entries are raft's own — the empty entry a
// leader appends on election, or a conf change. Comparing a read barrier
// against the data index would therefore wait for an index that never
// arrives.
//
// Everything a data command wrote at or below this index is visible before
// it advances: Apply runs inside the loop that then records this.
//
// It is tracked here rather than read back from the Storage because the two
// disagree after a crash. The data store runs with SyncWrites off — the Raft
// log is its durability — so a kill can lose data writes whose applied index
// raftdb has already fsynced, and internal/cluster recovers by passing the
// index it read back out of kvdb as GroupConfig.Applied. Answering from the
// store would report those un-replayed entries as applied, and since
// cluster.Node.ReadBarrier polls this to decide when a linearizable read may
// proceed, the barrier would admit reads against a data store still missing
// them: a snapshot that omits commits made seconds before it, which is a
// lost update as soon as the reader writes what it read back.
func (g *Group) AppliedIndex() uint64 { return g.applied.Load() }

// ConfState returns the group's membership as of the last applied conf
// change, or an empty state if none has been applied (production:
// persisted in snapshot metadata).
//
// The result is a clone. raftpb messages are protobuf-v2 generated and
// carry an internal mutex, so they must never be copied by value, and
// handing out the stored pointer would let a caller mutate the group's
// state under its own lock.
func (g *Group) ConfState() *raftpb.ConfState {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state == nil {
		return &raftpb.ConfState{}
	}
	return proto.Clone(g.state).(*raftpb.ConfState)
}

// Stop halts the tick loop (data remains for restart). Idempotent.
func (g *Group) Stop() {
	g.stopOnce.Do(func() { close(g.stop) })
	<-g.done
}

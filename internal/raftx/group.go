// Package raftx wires etcd-io/raft (v3.7) into per-partition Raft groups
// (spec §7.1). One Group = one partition's consensus unit. Groups on a
// node share the transport and apply pools (NebulaGraph lesson).
package raftx

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ApplyFunc applies one committed entry to the partition state machine
// (Badger batch + arena/index updates).
//
// It runs on the group's loop goroutine and MUST NOT call back into the
// Group — Propose and friends wait for that same goroutine, so a re-entrant
// call deadlocks.
type ApplyFunc func(data []byte) error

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
	Applied     uint64 // index already applied to the state machine
	Apply       ApplyFunc
	Transport   Transport
	TickMS      int // 100ms default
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
	ms   *raft.MemoryStorage // production: WAL-backed Storage impl
	rn   *raft.RawNode
	reqc chan request
	tick chan time.Duration
	stop chan struct{}
	done chan struct{}

	stopOnce sync.Once

	mu    sync.Mutex
	lead  uint64
	state *raftpb.ConfState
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
	g := &Group{
		cfg:  cfg,
		ms:   raft.NewMemoryStorage(),
		reqc: make(chan request),
		tick: make(chan time.Duration, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	rc := &raft.Config{
		ID:              cfg.Self,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         g.ms,
		Applied:         cfg.Applied,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		PreVote:         true, // avoid disruptive elections after netsplit
		CheckQuorum:     true,
	}
	rn, err := raft.NewRawNode(rc)
	if err != nil {
		return nil, err
	}
	g.rn = rn
	if len(cfg.Peers) > 0 {
		if err := rn.Bootstrap(cfg.Peers); err != nil {
			return nil, err
		}
	}
	go g.loop()
	return g, nil
}

// do runs fn on the loop goroutine and returns its result.
func (g *Group) do(fn func(*raft.RawNode) error) error {
	req := request{fn: fn, reply: make(chan error, 1)}
	select {
	case <-g.done:
		return ErrStopped
	case g.reqc <- req:
	}
	select {
	case <-g.done:
		return ErrStopped
	case err := <-req.reply:
		return err
	}
}

// Propose replicates data through the group (leader-only; raft enforces).
func (g *Group) Propose(data []byte) error {
	return g.do(func(rn *raft.RawNode) error { return rn.Propose(data) })
}

// ProposeConfChange replicates a membership change. Both the v1 ConfChange
// and the v2 joint-consensus form satisfy raftpb.ConfChangeI.
func (g *Group) ProposeConfChange(cc raftpb.ConfChangeI) error {
	return g.do(func(rn *raft.RawNode) error { return rn.ProposeConfChange(cc) })
}

// Step feeds an incoming message from a peer (transport entry point).
func (g *Group) Step(m *raftpb.Message) error {
	return g.do(func(rn *raft.RawNode) error { return rn.Step(m) })
}

// ReadIndex issues a linearizable read barrier (spec §7.4 follower reads);
// completion arrives as a ReadState in a subsequent Ready, after which the
// local applied index is >= the leader's commit index.
func (g *Group) ReadIndex(rctx []byte) {
	_ = g.do(func(rn *raft.RawNode) error { rn.ReadIndex(rctx); return nil })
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
		case req := <-g.reqc:
			req.reply <- req.fn(g.rn)
		}
		// Drain after every tick AND every request: waiting for the next
		// tick to persist a proposal's entries puts a TickMS-sized floor
		// under write latency that has nothing to do with the network.
		g.drainReady()
	}
}

// drainReady is the canonical raft Ready pump:
// snapshot -> persist -> send -> apply committed -> readstates -> advance.
func (g *Group) drainReady() {
	for g.rn.HasReady() {
		rd := g.rn.Ready()

		// 1. Persist. The snapshot must reach storage BEFORE the entries
		//    that follow it: MemoryStorage.ApplySnapshot resets the log, so
		//    appending first and applying the snapshot afterwards discards
		//    the entries just written.
		if !raft.IsEmptySnap(rd.Snapshot) {
			_ = g.ms.ApplySnapshot(rd.Snapshot)
		}
		if len(rd.Entries) > 0 {
			_ = g.ms.Append(rd.Entries)
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			_ = g.ms.SetHardState(rd.HardState)
		}

		// 2. Ship messages through the shared transport.
		if len(rd.Messages) > 0 {
			g.cfg.Transport.Send(rd.Messages)
		}

		// 3. Apply committed entries.
		for _, e := range rd.CommittedEntries {
			switch e.GetType() {
			case raftpb.EntryNormal:
				if len(e.GetData()) > 0 {
					_ = g.cfg.Apply(e.GetData()) // errors surface via txn status
				}
			case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
				g.applyConfChange(e)
			}
		}

		// 4. ReadStates answer outstanding ReadIndex barriers.
		for _, rs := range rd.ReadStates {
			_ = rs // production: wake the waiter, then serve from applied state
		}

		g.rn.Advance(rd)
	}
	if lead := g.rn.BasicStatus().Lead; lead != g.LeaderID() {
		g.mu.Lock()
		g.lead = lead
		g.mu.Unlock()
	}
}

// applyConfChange decodes and applies a membership entry. Both encodings
// must be handled: raft emits EntryConfChangeV2 for joint-consensus changes
// and for anything proposed as a ConfChangeV2, and an unhandled entry means
// ApplyConfChange is never called — the group's ConfState then silently
// diverges from its own log.
func (g *Group) applyConfChange(e *raftpb.Entry) {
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
	g.mu.Lock()
	g.state = st
	g.mu.Unlock()
}

// LeaderID returns the current known leader (0 = unknown).
func (g *Group) LeaderID() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lead
}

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

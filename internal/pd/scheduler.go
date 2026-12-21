package pd

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// SchedulerConfig tunes placement.
type SchedulerConfig struct {
	// Replicas is the target voter count per partition (spec §7.1: 3).
	Replicas int
	// MaxOpsPerStore caps concurrent in-flight operators touching one store
	// (spec §6.5: 2). Correct-but-unlimited scheduling is how a control
	// plane takes down the cluster it is repairing.
	MaxOpsPerStore int
	// LeaderImbalance is the fraction above the mean leader count that
	// triggers a transfer. 0 disables leader balancing.
	LeaderImbalance float64
	// MaxOperatorAge is how long an issued operator may stay in flight
	// before the scheduler stops waiting for it. 0 takes two minutes.
	//
	// It is a backstop, not the normal path: an operator is normally
	// retired the moment the directory shows its effect. But an operator
	// can be issued and never executed — the store that should run it
	// restarts, or the heartbeat carrying it is the one that fails — and
	// without an age limit that partition is excluded from every future
	// policy pass. Long enough that a split of a large partition is not
	// abandoned half way; short enough that a lost one costs a few
	// heartbeats.
	MaxOperatorAge time.Duration
	// SplitSize and MergeSize are the partition sizing thresholds
	// (spec §13: 16 GiB / 4 GiB). 0 takes the default; the policies are
	// switched off with NoSplit and NoMerge, not with a zero -- the two
	// used to mean the same thing in the comment and different things in
	// the code, and the code won.
	SplitSize uint64
	MergeSize uint64
	// NoSplit and NoMerge switch the sizing policies off. Requested
	// operators (Request) are still honoured: they are an instruction, not
	// a policy. A test cluster wants this, because its partitions are all
	// under any merge threshold and adjacent, and with the policy on PD
	// would fold them into one before the first transaction.
	NoSplit  bool
	NoMerge  bool
	Timeouts Timeouts
	// StoreRetireAfter is how long a store stays StoreDown before PD
	// retires it as StoreTombstone, for good: its id is never accepted
	// again. 0 takes 30 minutes.
	StoreRetireAfter time.Duration
	// AddTimeout is how long an add sequence may go without progress
	// before PD abandons it: its learner is removed, and the partition is
	// planned again elsewhere. Two clocks: until its ADD_LEARNER is issued
	// it is counted from the intent (the placeholder must appear); from
	// then on, from the ADD_LEARNER or the learner's last progress -- its
	// store reporting copy bytes received or installed, its being filled,
	// or its match index advancing -- so an add whose copy is moving is
	// never abandoned, however large the partition. 0 takes 20 minutes
	// (PD config add_timeout).
	AddTimeout time.Duration
	// MaxAddsPerStore caps the adds waiting on one target store -- intents
	// whose target does not vote yet, so is waiting for its placeholder or
	// its copy. More wait unstarted, rather than start and time out behind
	// the store's copy concurrency (2 in at once). 0 takes 2.
	MaxAddsPerStore int
	// ReplicaImbalance is how far, as a fraction of the mean store score
	// -- the bytes of the partitions a store votes in -- a store may be
	// above or below it before PD moves a replica (design §6). 0 switches rebalancing
	// off, as LeaderImbalance's 0 does leader balancing; an operator's
	// config takes DefaultReplicaImbalance when it names none (see
	// SizingConfig).
	ReplicaImbalance float64
	// MaxMovesPerStore caps the rebalance moves under way that any one
	// store is the source or target of, and MaxMoves those across the
	// cluster. 0 takes DefaultMaxMovesPerStore and DefaultMaxMoves.
	MaxMovesPerStore int
	MaxMoves         int
}

// MaxCopyRestarts is how many times, per add, a newer copy may restart the
// add's clock.
const MaxCopyRestarts = 3

// DefaultAddTimeout is SchedulerConfig.AddTimeout's when none is set.
const DefaultAddTimeout = 20 * time.Minute

// The rebalancing knobs' starting values (design §6).
const (
	DefaultReplicaImbalance = 0.2
	DefaultMaxMovesPerStore = 1
	DefaultMaxMoves         = 2
)

func (c SchedulerConfig) withDefaults() SchedulerConfig {
	if c.Replicas == 0 {
		c.Replicas = 3
	}
	if c.MaxOpsPerStore == 0 {
		c.MaxOpsPerStore = 2
	}
	if c.Timeouts == (Timeouts{}) {
		c.Timeouts = DefaultTimeouts()
	}
	if c.MaxOperatorAge == 0 {
		c.MaxOperatorAge = 2 * time.Minute
	}
	if c.SplitSize == 0 {
		c.SplitSize = 16 << 30 // spec §13 partition.split_size
	}
	if c.MergeSize == 0 {
		c.MergeSize = 4 << 30 // spec §13 partition.merge_size
	}
	if c.StoreRetireAfter == 0 {
		c.StoreRetireAfter = 30 * time.Minute
	}
	if c.AddTimeout == 0 {
		c.AddTimeout = DefaultAddTimeout
	}
	if c.MaxAddsPerStore == 0 {
		c.MaxAddsPerStore = 2
	}
	if c.MaxMovesPerStore == 0 {
		c.MaxMovesPerStore = DefaultMaxMovesPerStore
	}
	if c.MaxMoves == 0 {
		c.MaxMoves = DefaultMaxMoves
	}
	return c
}

// Scheduler decides placement.
//
// Plan is a pure function of (directory, now) plus the in-flight set. That
// makes every policy decision a table test, and a production incident
// replayable from a directory dump.
type Scheduler struct {
	cfg SchedulerConfig

	mu sync.Mutex
	// inflight maps partition id to the operator issued for it. One
	// operator per partition at a time: two concurrent membership changes
	// on one Raft group is exactly what single-step ConfChange forbids.
	inflight map[uint32]inflightOp
	// requested is the manual queue: splits and merges asked for by
	// RequestOperator, issued ahead of policy and regardless of size. See
	// Request.
	requested []request
	// term is the leadership inflight belongs to. See Lead.
	term uint64
	// retireTerm is the leadership RetireDue last ran in, and retireSince
	// when it first ran in it. See RetireDue.
	retireTerm  uint64
	retireSince time.Time
	// retireHeld is, per store due for retirement but still holding
	// replicas, the partitions it held when that was last logged, so it is
	// logged when they change rather than with every heartbeat.
	retireHeld map[uint64][]uint32
	// pending is the add sequence each partition is running: one at a
	// time, and the next step is always derived from the directory (see
	// addStepLocked). Leader-only memory, so it is cleared on a term
	// change and rebuilt from the placeholders and learners the stores
	// report (see resumeTargetLocked).
	pending map[uint32]addIntent
	// avoid holds, per partition, the stores an abandoned add was on and
	// how long each is not taken up again. Any abandon avoids its store
	// while the store still lists the partition's placeholder, for at most
	// AddTimeout: taken up again, the add would race the store's drop of
	// that placeholder (cluster's checkPlaceholders). One abandoned for its
	// timeout is avoided for the whole AddTimeout, listed or not: an add
	// that timed out there would time out there again.
	avoid map[uint32]map[uint64]avoidance
	// progress is each partition's log progress as its leader last
	// reported it: the leader's commit and each learner's match. Not
	// replicated -- it changes with every write, and replicating it would
	// be a PD log entry per heartbeat -- so it is cleared on a term change
	// and the next leader heartbeat fills it in. Until then nothing is
	// promoted, which costs a heartbeat. See ObserveProgress.
	progress map[uint32]logProgress
	// copying is, per partition and store, the copy progress the store
	// last reported (PartitionMetaPb.copy_progress): leader-only memory,
	// like progress. See ObserveCopy.
	copying map[uint32]map[uint64]CopyMark
	// quorumHeld is the conf_ver at which each partition's stopped
	// replica was last found unsafe to remove (see removeStoppedLocked),
	// so that is logged once rather than with every heartbeat.
	quorumHeld map[uint32]uint64
	// movedOff is, per partition, the store a rebalance last moved it off
	// and when: it is not moved back there for MoveBackHold. Leader-only
	// memory, like pending, and deliberately not replicated: a new leader
	// forgets it, and what keeps that leader from undoing a recent move is
	// the narrowing rule (a move only ever closes the gap it moves across;
	// see planReplicaBalanceLocked). The hold is a second guard, for sizes
	// that shift with writes.
	movedOff map[uint32]movedOff
	// ended is, per partition, a move this leader ended whose replicated
	// record may still stand (see resumeMovesLocked).
	ended map[uint32]Move
}

// PromoteLag is how far, in log entries, a filled learner's match index
// may trail its leader's commit index and still be promoted to voter
// (design §3 step 3: filled by a copy AND caught up with the log). A copy
// is installed at an index the log has moved past by the time it lands;
// the learner replays the rest from the log, and until it is within this
// many entries it would join the quorum holding less than it. 64 is a few
// heartbeats' worth of a busy partition's entries -- close enough that a
// promotion never waits on a replica far behind, loose enough that a
// steady write load does not hold a caught-up learner back for ever.
const PromoteLag = 64

// logProgress is a leader's report of its log: its commit index and each
// learner's match index.
type logProgress struct {
	commit uint64
	match  map[uint64]uint64
}

// addIntent is an add sequence under way: the store it adds, the store a
// move vacates (0 for a repair, whose victim pickVictimLocked chooses),
// and when it started.
//
// confVer is the partition's conf_ver as the sequence last saw it, and
// learner whether target was a learner then. A conf_ver one past confVer
// that made target a learner is the sequence's own step, whichever PD
// leader issued it; any other move is someone else's, and abandons it.
type addIntent struct {
	target, source uint64
	started        time.Time
	confVer        uint64
	learner        bool
	// adopted is set for an add PD took up from a learner already there
	// (resumeTargetLocked): perhaps one added for analytics. Abandoning
	// it removes the learner only while it is unfilled, when it serves
	// nothing.
	adopted bool
	// voterAt is when a move's target was first seen voting with its
	// source still in: the source's removal is ordered for AddTimeout
	// from then, and no longer.
	voterAt time.Time
	// learnerAt is when the add's clock last started past its CREATE
	// stage: its ADD_LEARNER issued, a learner found already there, or
	// the learner's last progress. Zero until then. See AddTimeout.
	learnerAt time.Time
	// lastMatch and filled are the learner's progress as last seen: its
	// match index, and whether its store reported it filled. copy is the
	// copy to it the add judges by -- the newest seen, with the furthest it
	// got -- and peak the furthest any copy got. newCopies counts the
	// clock restarts newer copies have had (MaxCopyRestarts). See
	// copyProgressedLocked.
	lastMatch uint64
	filled    bool
	copy      CopyMark
	peak      uint64
	newCopies int
}

// AvoidHold is the least time an abandoned add's store is avoided, listed
// placeholder or not: two store heartbeats (spec §6.5: every 5s). An add
// abandoned while its CREATE_REPLICA is out sees no placeholder yet, and
// the store's next heartbeat may list the one the order made.
const AvoidHold = 10 * time.Second

type avoidance struct {
	until time.Time
	// whileListed ends the avoidance early, once the store no longer
	// lists the partition as a placeholder -- but not before hold.
	whileListed bool
	hold        time.Time
}

// inflightOp is an issued operator and when it was issued.
//
// The timestamp is what makes the slot recoverable. Without it the only way
// out of this map was Ack, and for a long time nothing called Ack outside a
// test — so the first operator PD issued for a partition marked it busy
// forever, and every later pass over that partition (repair, split, merge,
// leader balance) skipped it. One operator each and the whole control plane
// was silently inert until a PD failover built a new Scheduler.
type inflightOp struct {
	op     *rpc.Operator
	issued time.Time
	// delivered is set once the executor's heartbeat has carried the
	// operator. Plan runs on EVERY store's heartbeat, and an operator it
	// issues while some other store is heartbeating used to be recorded
	// in flight and handed to nobody: OperatorsFor filtered the plan's
	// output by executor and the rest was dropped on the floor, to sit in
	// this map until MaxOperatorAge retired it two minutes later -- and
	// be re-planned into the same hole. No operator PD issued ever reached
	// a store unless that store's own heartbeat happened to trigger it.
	delivered bool
}

func NewScheduler(cfg SchedulerConfig) *Scheduler {
	return &Scheduler{
		cfg: cfg.withDefaults(), inflight: map[uint32]inflightOp{},
		pending: map[uint32]addIntent{}, avoid: map[uint32]map[uint64]avoidance{},
		progress: map[uint32]logProgress{}, quorumHeld: map[uint32]uint64{},
		copying:  map[uint32]map[uint64]CopyMark{},
		movedOff: map[uint32]movedOff{}, ended: map[uint32]Move{},
		retireHeld: map[uint64][]uint32{},
	}
}

// Lead says which term this node plans in. Operators issued in an earlier
// one are forgotten: another leader may have planned since, and a SPLIT
// still waiting to be delivered may name an id the other gave away.
func (s *Scheduler) Lead(term uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.term != term {
		s.term = term
		clear(s.inflight)
		clear(s.pending)
		clear(s.progress)
		clear(s.copying)
		clear(s.movedOff)
		clear(s.ended)
	}
}

// request is one manual operator, waiting for its partition to be free.
type request struct {
	kind rpc.Operator_Kind
	pid  uint32
}

// ErrBadRequest means RequestOperator asked for something the scheduler
// does not take orders for.
var ErrBadRequest = errors.New("pd: operator cannot be requested")

// Request queues a SPLIT or MERGE for a partition, to be issued on the next
// Plan that finds the partition free -- before any policy, and whatever
// the partition's size.
//
// The policy chain sizes partitions from the bytes their leaders report,
// which is what a production cluster needs and what a test cluster never
// reaches: its partitions are kilobytes, and the split threshold is
// gigabytes. A request is how an operator, or a chaos harness, puts a
// split under load without pretending about sizes. The request survives
// until it is issued or its partition disappears; it does not survive a
// PD failover, which is acceptable for a manual action -- the operator
// asks again.
func (s *Scheduler) Request(kind rpc.Operator_Kind, pid uint32) error {
	if kind != rpc.Operator_SPLIT && kind != rpc.Operator_MERGE {
		return fmt.Errorf("%w: %v", ErrBadRequest, kind)
	}
	if pid == 0 {
		return fmt.Errorf("%w: partition id 0", ErrBadRequest)
	}
	s.mu.Lock()
	s.requested = append(s.requested, request{kind: kind, pid: pid})
	s.mu.Unlock()
	return nil
}

// planRequestedLocked issues the queued requests whose partition is free.
//
// A request for a partition the directory no longer has is dropped: it
// was merged away, and there is nothing to act on. One that cannot be
// carried out right now -- the partition is busy, or has no neighbour to
// merge with yet -- stays queued.
func (s *Scheduler) planRequestedLocked(d *Directory) []*rpc.Operator {
	var ops []*rpc.Operator
	keep := s.requested[:0]
	for _, r := range s.requested {
		p, ok := d.Partitions[r.pid]
		if !ok {
			continue
		}
		if _, busy := s.inflight[r.pid]; busy {
			keep = append(keep, r)
			continue
		}
		var op *rpc.Operator
		switch r.kind {
		case rpc.Operator_SPLIT:
			op = s.splitOpLocked(d, p)
		case rpc.Operator_MERGE:
			op = s.mergeOpLocked(d, p)
		}
		if op == nil {
			keep = append(keep, r)
			continue
		}
		ops = append(ops, op)
		// Issued below by Plan, but the slot must be taken HERE so a second
		// request for the same partition in this queue waits its turn.
		s.holdLocked(op, inflightOp{op: op})
	}
	s.requested = keep
	return ops
}

// holdLocked takes the in-flight slot of every partition an operator
// touches: its own, and for a MERGE the donor as well. The donor is being
// sealed and copied; a split or merge issued for it meanwhile would change
// it underneath the acceptor replicas' copies, which each copy at a
// different moment past the seal. Caller holds mu.
func (s *Scheduler) holdLocked(op *rpc.Operator, f inflightOp) {
	s.inflight[op.GetPartitionId()] = f
	if op.GetKind() == rpc.Operator_MERGE && op.GetSource() != 0 {
		s.inflight[uint32(op.GetSource())] = f
	}
}

// mergeOpLocked builds a MERGE that keeps p: it absorbs its right-hand
// neighbour, or when it is the last partition, is absorbed by its
// left-hand one -- in which case the request still names the partition
// the caller pointed at, and what survives is the neighbour.
func (s *Scheduler) mergeOpLocked(d *Directory, p PartitionMeta) *rpc.Operator {
	if p.Range.Empty() {
		return nil
	}
	var right, left *PartitionMeta
	for _, pid := range sortedPartitions(d) {
		q := d.Partitions[pid]
		if q.ID == p.ID || q.Range.Empty() || !q.Range.Adjacent(p.Range) {
			continue
		}
		if q.Range.Lo == p.Range.Hi {
			q := q
			right = &q
		} else {
			q := q
			left = &q
		}
	}
	into, from := p, right
	if from == nil {
		if left == nil {
			return nil
		}
		into, from = *left, &p
	}
	if _, busy := s.inflight[into.ID]; busy {
		return nil
	}
	if _, busy := s.inflight[from.ID]; busy {
		return nil
	}
	if s.addingLocked(into.ID) || s.addingLocked(from.ID) ||
		placeholderListed(d, into.ID) || placeholderListed(d, from.ID) {
		return nil
	}
	return &rpc.Operator{
		Kind: rpc.Operator_MERGE, PartitionId: into.ID,
		Source: uint64(from.ID), ConfVer: into.ConfVer, Target: into.Leader,
	}
}

// addingLocked reports whether pid has an add under way, a move or a
// repair. A split or merge then would change the partition under it: the
// add's steps carry its conf_ver, and its copy its range. Caller holds mu.
func (s *Scheduler) addingLocked(pid uint32) bool {
	_, ok := s.pending[pid]
	return ok
}

// Ack marks a partition's operator complete, freeing its slot.
//
// Callers do not need this: Plan retires an operator on its own as soon as
// the directory shows the effect, which is the only signal that cannot be
// forgotten. It stays because an explicit "this is done" is occasionally
// worth having, and because it is how a test states the intent directly.
func (s *Scheduler) Ack(pid uint32) {
	s.mu.Lock()
	delete(s.inflight, pid)
	s.mu.Unlock()
}

// retireLocked clears in-flight operators that are finished, superseded or
// simply too old. Caller holds mu.
//
// Called at the top of every Plan, which is the point: the retirement rule
// runs wherever the scheduling rule runs, so there is no second call site to
// leave unwired.
func (s *Scheduler) retireLocked(d *Directory, now time.Time) {
	for pid, f := range s.inflight {
		switch {
		case operatorDone(f.op, d):
			delete(s.inflight, pid)
		case superseded(f.op, d):
			// The epoch moved under a SPLIT or MERGE -- most often the
			// leader's first heartbeat replacing PD's bootstrap count --
			// so the store will refuse this one. Re-plan it against the
			// epoch the directory has now rather than wait out its age;
			// nothing was done, so the request is simply still open.
			// A merge holds two slots; only the acceptor's re-queues it.
			delete(s.inflight, pid)
			if pid == f.op.GetPartitionId() {
				s.requested = append(s.requested, request{kind: f.op.GetKind(), pid: pid})
			}
		case now.Sub(f.issued) >= s.cfg.MaxOperatorAge:
			delete(s.inflight, pid)
		}
	}
}

// superseded reports whether a topology operator carries an epoch the
// directory has moved past. Replica operators handle this inside
// operatorDone; SPLIT and MERGE are only ever "done" by their effect, so
// a doomed one would otherwise sit until it aged out.
func superseded(op *rpc.Operator, d *Directory) bool {
	if k := op.GetKind(); k != rpc.Operator_SPLIT && k != rpc.Operator_MERGE {
		return false
	}
	p, ok := d.Partitions[op.GetPartitionId()]
	return ok && p.ConfVer != op.GetConfVer()
}

// operatorDone reports whether the directory already shows an operator's
// effect — or shows that it can no longer take effect.
//
// Both halves matter. A finished operator must free its slot so the next
// policy pass can act; so must a SUPERSEDED one, because cluster.ApplyOperator
// refuses an operator whose conf_ver no longer matches the group's, so an
// operator PD has moved past will never complete and must not keep blocking.
func operatorDone(op *rpc.Operator, d *Directory) bool {
	pid := op.GetPartitionId()
	p, ok := d.Partitions[pid]
	if !ok {
		// The partition is gone — merged away, most likely. Nothing left to
		// schedule for it.
		return op.GetKind() != rpc.Operator_SPLIT
	}
	switch op.GetKind() {
	case rpc.Operator_CREATE_REPLICA:
		return createDone(op, p, d) || p.ConfVer != op.GetConfVer()
	case rpc.Operator_ADD_REPLICA:
		return p.HasVoter(op.GetTarget()) || p.ConfVer != op.GetConfVer()
	case rpc.Operator_REMOVE_REPLICA:
		return !p.HasVoter(op.GetTarget()) || p.ConfVer != op.GetConfVer()
	case rpc.Operator_MOVE_REPLICA:
		return (p.HasVoter(op.GetTarget()) && !p.HasVoter(op.GetSource())) ||
			p.ConfVer != op.GetConfVer()
	case rpc.Operator_ADD_LEARNER:
		return p.HasLearner(op.GetTarget()) || p.ConfVer != op.GetConfVer()
	case rpc.Operator_REMOVE_LEARNER:
		return !p.HasLearner(op.GetTarget()) || p.ConfVer != op.GetConfVer()
	case rpc.Operator_TRANSFER_LEADER:
		return p.Leader == op.GetTarget()
	case rpc.Operator_SPLIT:
		_, born := d.Partitions[op.GetNewPartitionId()]
		return born
	case rpc.Operator_MERGE:
		_, donor := d.Partitions[uint32(op.GetSource())]
		return !donor
	}
	return true // an operator kind nothing can observe must not pin a slot
}

// createDone reports whether the target of a CREATE_REPLICA holds the
// replica it ordered: its heartbeat reports the partition as a
// placeholder, or as a filled replica of a member.
//
// Not merely listed. A store can list the partition with an old replica,
// removed or stale and not yet dropped, and the order is refused there
// until it is (cluster.ErrReplicaToReplace); taking the listing for the
// placeholder would make that old replica the learner.
func createDone(op *rpc.Operator, p PartitionMeta, d *Directory) bool {
	st, ok := d.Stores[op.GetTarget()]
	if !ok {
		return false
	}
	if slices.Contains(st.Placeholders, p.ID) {
		return true
	}
	member := p.HasVoter(op.GetTarget()) || p.HasLearner(op.GetTarget())
	return member && slices.Contains(st.Filled, p.ID)
}

// OperatorsFor returns the operators addressed to one store.
//
// Exactly one store per operator, and it is the partition's LEADER. Every
// operator here ends in a proposal to the partition's Raft group — a
// ConfChange, a leadership transfer, a split command — and the leader is the
// one replica that can make all of them. Addressing every voter, which is
// what this used to do, meant all three ran the same instruction: two lost
// the epoch check and logged about it, and an ADD_REPLICA could be handed to
// a store that was not a voter and could not propose at all.
//
// An operator addressed to nobody — a partition with no voters, or none this
// directory can name — is not delivered and ages out of the in-flight map
// rather than pinning the partition.
//
// Everything in flight for this store that has not been handed over yet,
// whichever heartbeat planned it. Each operator is delivered once; a
// store that loses it (restarts before running it) gets it again only
// after MaxOperatorAge retires the slot and the policy re-plans.
func (s *Scheduler) OperatorsFor(store uint64, d *Directory, now time.Time) []*rpc.Operator {
	s.Plan(d, now)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*rpc.Operator
	for pid, f := range s.inflight {
		// A CREATE_REPLICA goes with every heartbeat of its target until
		// the target reports it done: it is idempotent, and is refused
		// while an old replica waits to be dropped, which the next one
		// may find done. Plan retired it already if the conf_ver it
		// carries has moved, so the one sent is never stale.
		again := f.op.GetKind() == rpc.Operator_CREATE_REPLICA
		if (f.delivered && !again) || executorFor(f.op, d) != store {
			continue
		}
		f.delivered = true
		s.inflight[pid] = f
		out = append(out, f.op)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetPartitionId() < out[j].GetPartitionId() })
	return out
}

// executorFor names the store that should run an operator, or 0 for none.
//
// The leader when the directory knows it, otherwise the lowest voter —
// deterministically, so two heartbeats arriving in either order agree about
// who was asked. A CREATE_REPLICA alone is run by its target: it makes the
// target's placeholder, and proposes nothing.
func executorFor(op *rpc.Operator, d *Directory) uint64 {
	p, ok := d.Partitions[op.GetPartitionId()]
	if !ok {
		return 0
	}
	if op.GetKind() == rpc.Operator_CREATE_REPLICA {
		return op.GetTarget()
	}
	if p.Leader != 0 && p.HasVoter(p.Leader) {
		return p.Leader
	}
	var lowest uint64
	for _, v := range p.Voters {
		if lowest == 0 || v < lowest {
			lowest = v
		}
	}
	return lowest
}

// Plan runs the policy chain and records what it issued.
//
// The chain order is the policy (spec §6.5): replica-count correctness is a
// DURABILITY problem and outranks balance, which is a tidiness one.
func (s *Scheduler) Plan(d *Directory, now time.Time) []*rpc.Operator {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Retire before planning. An operator whose effect the directory already
	// shows, or that the directory has moved past, is finished — and one
	// older than MaxOperatorAge is presumed lost. Either way its partition
	// becomes schedulable again here, and nowhere else.
	s.retireLocked(d, now)
	// Before the chain, which may stop at any step: a recorded move with
	// no intent here is resumed whatever this plan issues, or its record
	// would be cleared for want of one (see MoveRecords).
	s.resumeMovesLocked(d, now)

	budget := map[uint64]int{}
	for _, f := range s.inflight {
		budget[f.op.GetTarget()]++
	}

	// The chain order IS the policy (spec §6.5). Replica-count correctness
	// is a durability problem and outranks sizing; sizing outranks balance,
	// which is only tidiness. Each step runs only if nothing more urgent
	// was found — mixing them lets a cheap transfer consume the budget an
	// urgent repair needed.
	// Requests come first: they are an operator's explicit instruction,
	// and they are not size-gated, so nothing in the chain below would
	// ever issue them.
	var ops []*rpc.Operator
	ops = append(ops, s.planRequestedLocked(d)...)
	if len(ops) == 0 {
		ops = append(ops, s.planReplicaCountLocked(d, now, budget)...)
	}
	if len(ops) == 0 {
		ops = append(ops, s.planSplitLocked(d)...)
	}
	if len(ops) == 0 {
		ops = append(ops, s.planMergeLocked(d)...)
	}
	if len(ops) == 0 {
		ops = append(ops, s.planReplicaBalanceLocked(d, now, budget)...)
	}
	if len(ops) == 0 {
		ops = append(ops, s.planLeaderBalanceLocked(d, now, budget)...)
	}
	for _, op := range ops {
		s.holdLocked(op, inflightOp{op: op, issued: now})
	}
	return ops
}

func (s *Scheduler) planReplicaCountLocked(d *Directory, now time.Time, budget map[uint64]int) []*rpc.Operator {
	var ops []*rpc.Operator
	// What is kept per partition goes with a partition merged away.
	for pid := range s.pending {
		if _, ok := d.Partitions[pid]; !ok {
			delete(s.pending, pid)
		}
	}
	for pid := range s.progress {
		if _, ok := d.Partitions[pid]; !ok {
			delete(s.progress, pid)
		}
	}
	for pid := range s.copying {
		if _, ok := d.Partitions[pid]; !ok {
			delete(s.copying, pid)
		}
	}
	for pid := range s.quorumHeld {
		if _, ok := d.Partitions[pid]; !ok {
			delete(s.quorumHeld, pid)
		}
	}
	for pid, stores := range s.avoid {
		if _, ok := d.Partitions[pid]; !ok {
			delete(s.avoid, pid)
			continue
		}
		for store := range stores {
			if !s.avoidedLocked(d, pid, store, now) {
				delete(stores, store)
			}
		}
		if len(stores) == 0 {
			delete(s.avoid, pid)
		}
	}
	// Rebalance moves go last: what restores a replica takes the budget
	// before what only tidies.
	pids := sortedPartitions(d)
	slices.SortStableFunc(pids, func(a, b uint32) int {
		move := func(pid uint32) int {
			if s.pending[pid].source != 0 {
				return 1
			}
			return 0
		}
		return move(a) - move(b)
	})
	adds := s.addsPerTargetLocked(d)
	for _, pid := range pids {
		if _, busy := s.inflight[pid]; busy {
			continue
		}
		p := d.Partitions[pid]
		if _, adding := s.pending[pid]; adding {
			op, running := s.advanceAddLocked(d, p, now, budget)
			if op != nil {
				budget[op.GetTarget()]++
				ops = append(ops, op)
			}
			if running || op != nil {
				continue
			}
			// Finished or abandoned with nothing to undo: the partition
			// is planned afresh below.
		}
		healthy := s.healthyLocked(d, p, now)
		switch {
		case healthy < s.cfg.Replicas:
			// Every add is a sequence (see addStepLocked), one per
			// partition. An add a previous leader started is carried on
			// rather than a second begun beside it.
			tgt := s.resumeTargetLocked(d, p, now, budget)
			if tgt != 0 && adds[tgt] >= s.cfg.MaxAddsPerStore {
				continue // the add under way there waits its turn
			}
			if tgt == 0 {
				tgt = s.pickTargetLocked(d, p, now, budget, adds)
			}
			if tgt == 0 {
				// No store to add to. A stopped replica is made room for
				// on its own store: removed, and then added back there
				// by the sequence above, at the conf_ver its removal made.
				op := s.removeStoppedLocked(d, p, now, budget)
				if op == nil {
					op = s.removeDeadLearnerLocked(d, p, now, budget)
				}
				if op != nil {
					budget[op.GetTarget()]++
					ops = append(ops, op)
				}
				continue
			}
			a := addIntent{
				target: tgt, started: now, confVer: p.ConfVer,
				learner: p.HasLearner(tgt), adopted: p.HasLearner(tgt),
			}
			adds[tgt]++
			op := s.addStepLocked(d, p, tgt)
			startedLearnerLocked(&a, op, now)
			s.pending[pid] = a
			if op != nil {
				budget[tgt]++
				ops = append(ops, op)
			}
		case len(p.Voters) > s.cfg.Replicas:
			victim := s.pickVictimLocked(d, p, now)
			if victim == 0 {
				continue
			}
			budget[victim]++
			ops = append(ops, &rpc.Operator{
				Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: pid,
				Target: victim, ConfVer: p.ConfVer,
			})
		default:
			if op := s.removeDeadLearnerLocked(d, p, now, budget); op != nil {
				budget[op.GetTarget()]++
				ops = append(ops, op)
			}
		}
	}
	return ops
}

// removeDeadLearnerLocked is the REMOVE_LEARNER of a learner of p whose
// store is down or retired, or nil. Repair moves a dead store's voters
// off it; this does the same for its learners, which nothing else
// removes, so the store, once it holds nothing, can be retired (see
// RetireDue). A learner holds no vote, so removing one never costs a
// quorum. Caller holds mu, and p has no add under way.
func (s *Scheduler) removeDeadLearnerLocked(d *Directory, p PartitionMeta, now time.Time, budget map[uint64]int) *rpc.Operator {
	for _, l := range p.Learners {
		st, ok := d.Stores[l]
		if !ok {
			continue
		}
		if state := st.StateAt(now, s.cfg.Timeouts); state != StoreDown && state != StoreTombstone {
			continue
		}
		if budget[l] >= s.cfg.MaxOpsPerStore {
			return nil
		}
		log.Printf("pd: partition %d: its learner on store %d, which is down, is removed", p.ID, l)
		return &rpc.Operator{
			Kind: rpc.Operator_REMOVE_LEARNER, PartitionId: p.ID,
			Target: l, ConfVer: p.ConfVer,
		}
	}
	return nil
}

// removeStoppedLocked is the first half of rebuilding a stopped replica
// in place, for a partition with no free store to add to: a merge
// acceptor stuck on its donor, say, in a cluster of as many stores as
// replicas (design §5). It returns the REMOVE_REPLICA of a stopped voter
// on an Up store; with the voter gone, the store is free, and the
// next pass adds it back there by the learner-first sequence, at the
// conf_ver the removal made, which the store's tombstone of it allows.
// The re-add is an ordinary repair: nothing avoids the store unless an
// add to it was abandoned.
//
// Never below a quorum: the removal must leave a majority of the voters
// that remain live. When it would not, nothing is done here, and it is
// logged once per conf_ver; a free store, when there is one, is added to
// first instead (the caller only gets here with none). Caller holds mu.
func (s *Scheduler) removeStoppedLocked(d *Directory, p PartitionMeta, now time.Time, budget map[uint64]int) *rpc.Operator {
	var victim uint64
	for _, v := range p.Voters {
		st, ok := d.Stores[v]
		if !slices.Contains(p.StoppedReplicas, v) || !ok || st.StateAt(now, s.cfg.Timeouts) != StoreUp ||
			s.avoidedLocked(d, p.ID, v, now) {
			continue
		}
		victim = v
		break
	}
	if victim == 0 {
		return nil
	}
	live := s.healthyLocked(d, p, now)
	if quorum := (len(p.Voters)-1)/2 + 1; live < quorum {
		if s.quorumHeld[p.ID] != p.ConfVer {
			s.quorumHeld[p.ID] = p.ConfVer
			log.Printf("pd: partition %d: replica on store %d is stopped and there is no free store, "+
				"but removing it would leave %d live of %d voters, short of a quorum of %d; not removed",
				p.ID, victim, live, len(p.Voters)-1, quorum)
		}
		return nil
	}
	delete(s.quorumHeld, p.ID)
	if budget[victim] >= s.cfg.MaxOpsPerStore {
		return nil
	}
	log.Printf("pd: partition %d: replica on store %d is stopped and there is no free store; "+
		"removing it, to add it back there from a copy", p.ID, victim)
	return &rpc.Operator{
		Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: p.ID,
		Target: victim, ConfVer: p.ConfVer,
	}
}

// healthyLocked counts p's voters that are serving: a voter whose store
// is up (or only disconnected) and whose replica is not stopped.
func (s *Scheduler) healthyLocked(d *Directory, p PartitionMeta, now time.Time) int {
	healthy := 0
	for _, v := range p.Voters {
		if slices.Contains(p.StoppedReplicas, v) {
			continue // its store is up; the replica is not
		}
		if st, ok := d.Stores[v]; ok && actionable(st.StateAt(now, s.cfg.Timeouts)) == liveVoter {
			healthy++
		}
	}
	return healthy
}

// addStepLocked is the next step of adding target to p, derived from the
// directory alone, so a PD that has just taken over derives the same one:
//
//   - target holds no replica of p -- not a placeholder, and not a filled
//     member -- CREATE_REPLICA, carrying p's range and voters, run by the
//     target. An old replica the store still lists is not one: the order
//     is refused until the store drops it, and sent again until then;
//   - a placeholder on target that is not a learner: ADD_LEARNER;
//   - a learner whose store reports p filled, by a copy, as a running
//     replica, and whose match the leader reports within PromoteLag of
//     its commit: ADD_REPLICA, which promotes it;
//   - a learner still a placeholder, or filled and still catching up
//     with the log: nil, waiting;
//   - a voter: nil, the add is done.
//
// Every step carries p's conf_ver as the directory has it now. Caller
// holds mu.
func (s *Scheduler) addStepLocked(d *Directory, p PartitionMeta, target uint64) *rpc.Operator {
	if p.HasVoter(target) {
		return nil
	}
	var placeholder, filled bool
	if st, ok := d.Stores[target]; ok {
		placeholder = slices.Contains(st.Placeholders, p.ID)
		filled = slices.Contains(st.Filled, p.ID)
	}
	op := &rpc.Operator{PartitionId: p.ID, Target: target, ConfVer: p.ConfVer}
	switch learner := p.HasLearner(target); {
	case learner && filled && s.caughtUpLocked(p.ID, target):
		op.Kind = rpc.Operator_ADD_REPLICA
	case learner && (placeholder || filled):
		return nil
	case placeholder:
		op.Kind = rpc.Operator_ADD_LEARNER
	default:
		// No replica at all, or a learner whose store holds none: the
		// leader's copy needs a placeholder to land in.
		op.Kind = rpc.Operator_CREATE_REPLICA
		op.RangeLo, op.RangeHi = p.Range.Lo, p.Range.Hi
		op.Voters = append([]uint64(nil), p.Voters...)
	}
	return op
}

// advanceAddLocked moves p's add sequence on. It returns the operator to
// issue, if any, and whether the sequence is still running. Caller holds
// mu, and p has no operator in flight.
//
// The sequence is abandoned when it has gone AddTimeout without progress
// (see SchedulerConfig.AddTimeout); when p's
// conf_ver has moved by anything but its own step, because an order
// carrying the old conf_ver is refused, and could be refused for good (a
// tombstone's stamp can pass it), so nothing is sent at it again; when its
// target is down, or retired or drained, so it cannot finish; and, for a
// repair, when p has its voters back, so it is not wanted. Abandoning removes
// the learner if one was added. A placeholder that never became one is
// left to its store, which drops it once p's conf_ver passes the one it
// was ordered at, once p is gone from the directory, or once it is older
// than AddTimeout and a margin without being a member (cluster's
// checkPlaceholders): PD has no order that drops a placeholder.
func (s *Scheduler) advanceAddLocked(d *Directory, p PartitionMeta, now time.Time, budget map[uint64]int) (*rpc.Operator, bool) {
	a := s.pending[p.ID]
	ownStep := p.ConfVer == a.confVer+1 && !a.learner && p.HasLearner(a.target)
	clock := s.addClockLocked(d, p, &a, now)
	switch {
	case p.HasVoter(a.target):
		if a.source == 0 || !p.HasVoter(a.source) {
			s.endAddLocked(p.ID)
			return nil, false
		}
		if s.healthyLocked(d, p, now) < len(p.Voters) {
			// A voter stopped serving during the move. The excess is
			// trimmed by health instead (pickVictimLocked), so the one
			// removed is the one not serving, never a source that is.
			s.endAddLocked(p.ID)
			return nil, false
		}
		// A move lasts until its source is gone, not merely ordered out:
		// a removal lost with a PD leader, or aged out, is ordered again,
		// by this leader or from the record by the next -- for AddTimeout
		// from when the target began to vote. A source still in after
		// that is refusing to go, and ordering it again is not going to
		// change that: the move ends, and the excess is trimmed by health.
		if a.voterAt.IsZero() {
			a.voterAt = now
		}
		if now.Sub(a.voterAt) >= s.cfg.AddTimeout {
			log.Printf("pd: ERROR: partition %d: store %d has voted for %v and the move's source, store %d, "+
				"is still a voter; the move is given up", p.ID, a.target, now.Sub(a.voterAt), a.source)
			s.endAddLocked(p.ID)
			return nil, false
		}
		a.confVer, a.learner = p.ConfVer, false
		s.pending[p.ID] = a
		return s.vacateLocked(p, a), true
	case now.Sub(clock) >= s.cfg.AddTimeout:
		log.Printf("pd: partition %d: adding store %d has made no progress in %v; abandoned",
			p.ID, a.target, s.cfg.AddTimeout)
		return s.abandonAddLocked(d, p, a, now, true), false
	case p.ConfVer != a.confVer && !ownStep:
		log.Printf("pd: partition %d: its conf_ver moved from %d to %d under the add of store %d; abandoned",
			p.ID, a.confVer, p.ConfVer, a.target)
		return s.abandonAddLocked(d, p, a, now, false), false
	case !targetLive(d, a.target, now, s.cfg.Timeouts):
		log.Printf("pd: partition %d: store %d is gone; its add is abandoned", p.ID, a.target)
		return s.abandonAddLocked(d, p, a, now, false), false
	case a.source == 0 && s.healthyLocked(d, p, now) >= s.cfg.Replicas:
		log.Printf("pd: partition %d: its voters are back; the add of store %d is abandoned", p.ID, a.target)
		return s.abandonAddLocked(d, p, a, now, false), false
	}
	a.confVer, a.learner = p.ConfVer, p.HasLearner(a.target)
	op := s.addStepLocked(d, p, a.target)
	limit := s.cfg.MaxOpsPerStore
	if a.source != 0 {
		limit-- // a move never takes a store's last slot: a repair may need it
	}
	if op != nil && budget[a.target] >= limit {
		op = nil // its turn comes
	}
	startedLearnerLocked(&a, op, now)
	s.pending[p.ID] = a
	return op, true
}

// ObserveProgress records a partition leader's report of its log: its
// commit index and each learner's match index. The heartbeat calls it
// with the leader's own entry; a promotion waits on it (PromoteLag).
func (s *Scheduler) ObserveProgress(pid uint32, commit uint64, match map[uint64]uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.progress[pid] = logProgress{commit: commit, match: maps.Clone(match)}
}

// CopyMark is a store's report of a copy of a partition: which copy, by
// its raft snapshot's index and term, and the furthest it got with it
// (PartitionMetaPb.copy_progress): never lowered for one copy, so work
// redone from the first byte does not raise it.
type CopyMark struct{ Index, Term, Furthest uint64 }

// ObserveCopy records a store's copy mark for pid. It restarts the clock
// of an add to that store only when it rises past the furthest the add has
// seen: further with the same copy, or a new copy that has got beyond
// where the last one got (see addClockLocked).
func (s *Scheduler) ObserveCopy(pid uint32, store uint64, m CopyMark) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.copying[pid] == nil {
		s.copying[pid] = map[uint64]CopyMark{}
	}
	s.copying[pid][store] = m
}

// addClockLocked is when a's timeout is counted from (see AddTimeout),
// after recording in a the progress its learner has made since last seen.
// Caller holds mu.
func (s *Scheduler) addClockLocked(d *Directory, p PartitionMeta, a *addIntent, now time.Time) time.Time {
	if a.learnerAt.IsZero() {
		if !p.HasLearner(a.target) {
			return a.started // the CREATE stage
		}
		a.learnerAt = now // a learner already there: adopted, or resumed
	}
	progressed := false
	if m, ok := s.progress[p.ID].match[a.target]; ok && m > a.lastMatch {
		a.lastMatch, progressed = m, true
	}
	st, ok := d.Stores[a.target]
	filled := ok && slices.Contains(st.Filled, p.ID)
	if filled && !a.filled {
		progressed = true
	}
	a.filled = filled
	if copyProgressed(a, s.copying[p.ID][a.target]) {
		progressed = true
	}
	if progressed {
		a.learnerAt = now
	}
	return a.learnerAt
}

// copyProgressed records in a the store's latest copy mark c and reports
// whether it is progress. Each copy is judged by its own high-water mark,
// by identity (index, term):
//   - the same copy getting further is progress; started again from its
//     first byte it is not, until it passes where it got;
//   - a newer copy is progress once, when it first reports -- the add's
//     first copy, or a rebuild of one that failed, however far that got --
//     and from then on is judged by its own mark; but only MaxCopyRestarts
//     rebuilds per add restart the clock. Past them a newer copy is
//     progress only beyond the furthest any copy got, so an endless chain
//     of failing rebuilds is abandoned;
//   - an older copy than the one judged by is ignored.
func copyProgressed(a *addIntent, c CopyMark) bool {
	if c.Furthest == 0 {
		return false
	}
	progressed := false
	switch {
	case c.Index == a.copy.Index && c.Term == a.copy.Term:
		if c.Furthest > a.copy.Furthest {
			a.copy.Furthest = c.Furthest
			progressed = a.newCopies <= MaxCopyRestarts || c.Furthest > a.peak
		}
	case c.Index > a.copy.Index || (c.Index == a.copy.Index && c.Term > a.copy.Term):
		first := a.copy == (CopyMark{})
		a.copy = c
		switch {
		case first:
			progressed = true
		case a.newCopies < MaxCopyRestarts:
			a.newCopies++
			progressed = true
		default:
			a.newCopies = MaxCopyRestarts + 1 // past the cap: judged by peak
			progressed = c.Furthest > a.peak
		}
	}
	a.peak = max(a.peak, c.Furthest)
	return progressed
}

// startedLearnerLocked starts a's learner clock when op, about to be
// issued for it, is its ADD_LEARNER. Caller holds mu.
func startedLearnerLocked(a *addIntent, op *rpc.Operator, now time.Time) {
	if op != nil && op.GetKind() == rpc.Operator_ADD_LEARNER && a.learnerAt.IsZero() {
		a.learnerAt = now
	}
}

// addsPerTargetLocked counts, per store, the adds under way whose target
// does not vote yet: waiting for a placeholder or a copy. Caller holds mu.
func (s *Scheduler) addsPerTargetLocked(d *Directory) map[uint64]int {
	adds := map[uint64]int{}
	for pid, a := range s.pending {
		if !d.Partitions[pid].HasVoter(a.target) {
			adds[a.target]++
		}
	}
	return adds
}

// caughtUpLocked reports whether learner's match, as pid's leader last
// reported it, is within PromoteLag of the leader's commit. No report is
// not caught up. Caller holds mu.
func (s *Scheduler) caughtUpLocked(pid uint32, learner uint64) bool {
	pr, ok := s.progress[pid]
	if !ok {
		return false
	}
	m, ok := pr.match[learner]
	return ok && m+PromoteLag >= pr.commit
}

// targetLive reports whether an add's target can still finish it: up, or
// only disconnected -- a GC pause must not abandon an add.
func targetLive(d *Directory, target uint64, now time.Time, cfg Timeouts) bool {
	st, ok := d.Stores[target]
	return ok && actionable(st.StateAt(now, cfg)) == liveVoter
}

// abandonAddLocked ends p's add sequence, avoids its target (see avoid),
// and returns the REMOVE_LEARNER that undoes it if its learner was added.
// A learner the add adopted is removed only while it is unfilled: once
// filled it serves reads, as the analytics learner it may have been.
// Caller holds mu.
func (s *Scheduler) abandonAddLocked(d *Directory, p PartitionMeta, a addIntent, now time.Time, timedOut bool) *rpc.Operator {
	s.endAddLocked(p.ID)
	if s.avoid[p.ID] == nil {
		s.avoid[p.ID] = map[uint64]avoidance{}
	}
	s.avoid[p.ID][a.target] = avoidance{
		until: now.Add(s.cfg.AddTimeout), whileListed: !timedOut, hold: now.Add(AvoidHold),
	}
	if !p.HasLearner(a.target) {
		return nil
	}
	if st, ok := d.Stores[a.target]; a.adopted && ok && slices.Contains(st.Filled, p.ID) {
		return nil
	}
	return &rpc.Operator{
		Kind: rpc.Operator_REMOVE_LEARNER, PartitionId: p.ID,
		Target: a.target, ConfVer: p.ConfVer,
	}
}

// vacateLocked is a finished move's last step: its source removed, or,
// when the source leads, MOVE_REPLICA, which hands leadership to the new
// voter first. A repair has no source; pickVictimLocked chooses what goes.
func (s *Scheduler) vacateLocked(p PartitionMeta, a addIntent) *rpc.Operator {
	if a.source == 0 || !p.HasVoter(a.source) {
		return nil
	}
	op := &rpc.Operator{
		Kind: rpc.Operator_REMOVE_REPLICA, PartitionId: p.ID,
		Target: a.source, ConfVer: p.ConfVer,
	}
	if p.Leader == a.source {
		op.Kind, op.Source, op.Target = rpc.Operator_MOVE_REPLICA, a.source, a.target
	}
	return op
}

// resumeTargetLocked finds an add of p already under way, for a leader
// with no record of it: a learner that is no voter, or a placeholder of p,
// on an Up store. The furthest along is taken -- a filled learner, then
// any learner, then a placeholder -- so the sequence goes on from where
// it is. 0 for none. Caller holds mu.
//
// A learner added for analytics is indistinguishable here from one an
// add left: under-replicated, PD promotes it. Durability outranks the
// analytics capacity it gave.
func (s *Scheduler) resumeTargetLocked(d *Directory, p PartitionMeta, now time.Time, budget map[uint64]int) uint64 {
	var best uint64
	bestRank := 0
	for _, id := range sortedStores(d) {
		st := d.Stores[id]
		if p.HasVoter(id) || st.StateAt(now, s.cfg.Timeouts) != StoreUp ||
			budget[id] >= s.cfg.MaxOpsPerStore || s.avoidedLocked(d, p.ID, id, now) {
			continue
		}
		rank := 0
		switch learner := p.HasLearner(id); {
		case learner && slices.Contains(st.Filled, p.ID):
			rank = 3
		case learner:
			rank = 2
		case slices.Contains(st.Placeholders, p.ID):
			rank = 1
		}
		if rank > bestRank {
			best, bestRank = id, rank
		}
	}
	return best
}

// avoidedLocked reports whether an abandoned add still keeps store from
// being taken up for pid. Caller holds mu.
func (s *Scheduler) avoidedLocked(d *Directory, pid uint32, store uint64, now time.Time) bool {
	a, ok := s.avoid[pid][store]
	if !ok || !now.Before(a.until) {
		return false
	}
	if !a.whileListed || now.Before(a.hold) {
		return true
	}
	st, ok := d.Stores[store]
	return ok && slices.Contains(st.Placeholders, pid)
}

// voterHealth classifies a store for placement purposes.
type voterHealth int

const (
	liveVoter voterHealth = iota
	deadVoter
)

// actionable maps a lifecycle state to whether the scheduler may act.
//
// StoreDisconnected counts as a LIVE voter so no replacement is scheduled,
// but pickTarget still refuses it as a destination. That asymmetry is the
// point — a GC pause must cost nothing.
func actionable(st StoreState) voterHealth {
	switch st {
	case StoreUp, StoreDisconnected:
		return liveVoter
	default:
		return deadVoter
	}
}

// pickTargetLocked chooses where to put a new replica: an Up store that does
// not already hold one, with room for its copy, the most free space first.
//
// Room is free space of at least the partition's size and the margin a
// store keeps when it takes a copy (snapfile.Margin), or it would refuse
// it. A store that reports no capacity reports nothing about its space: it
// is not known to be full, so it stays eligible, but sorts after every
// store known to have room.
func (s *Scheduler) pickTargetLocked(d *Directory, p PartitionMeta, now time.Time, budget, adds map[uint64]int) uint64 {
	b := sizeOf(d, p)
	need := b + snapfile.Margin(b)
	var best uint64
	var bestKnown bool
	var bestFree uint64
	for _, id := range sortedStores(d) {
		st := d.Stores[id]
		if st.StateAt(now, s.cfg.Timeouts) != StoreUp {
			continue
		}
		if p.HasVoter(id) || s.avoidedLocked(d, p.ID, id, now) {
			continue
		}
		if budget[id] >= s.cfg.MaxOpsPerStore || adds[id] >= s.cfg.MaxAddsPerStore {
			continue
		}
		known := st.Capacity > 0
		if known && st.Available < need {
			continue
		}
		if best == 0 || (known && !bestKnown) || (known == bestKnown && st.Available > bestFree) {
			best, bestKnown, bestFree = id, known, st.Available
		}
	}
	return best
}

// pickVictimLocked chooses which excess replica to drop: the least healthy
// store first.
func (s *Scheduler) pickVictimLocked(d *Directory, p PartitionMeta, now time.Time) uint64 {
	var best uint64
	bestScore := -1
	for _, v := range p.Voters {
		st, ok := d.Stores[v]
		score := 3 // unknown store: first to go after a stopped replica
		switch {
		case slices.Contains(p.StoppedReplicas, v):
			score = 4 // a stopped replica goes before any store-level doubt
		case ok:
			switch st.StateAt(now, s.cfg.Timeouts) {
			case StoreUp:
				score = 0
			case StoreDisconnected:
				score = 1
			default:
				score = 2
			}
		}
		if score > bestScore {
			best, bestScore = v, score
		}
	}
	return best
}

// planLeaderBalanceLocked moves leadership off a store carrying more than
// its share. Leader transfer is the CHEAP rebalance — no data moves — which
// is why spec §6.5 tries it before a replica move.
func (s *Scheduler) planLeaderBalanceLocked(d *Directory, now time.Time, budget map[uint64]int) []*rpc.Operator {
	if s.cfg.LeaderImbalance <= 0 || len(d.Stores) == 0 || len(d.Partitions) == 0 {
		return nil
	}
	counts := map[uint64]int{}
	for _, p := range d.Partitions {
		if p.Leader != 0 {
			counts[p.Leader]++
		}
	}
	// A retired store stays in the directory, so its id is refused for
	// good; it holds no share of the leaders.
	stores := 0
	for _, st := range d.Stores {
		if st.Explicit != StoreTombstone {
			stores++
		}
	}
	if stores == 0 {
		return nil
	}
	mean := float64(len(d.Partitions)) / float64(stores)
	limit := mean * (1 + s.cfg.LeaderImbalance)

	for _, pid := range sortedPartitions(d) {
		if _, busy := s.inflight[pid]; busy {
			continue
		}
		p := d.Partitions[pid]
		if p.Leader == 0 || float64(counts[p.Leader]) <= limit {
			continue
		}
		for _, v := range p.Voters {
			if v == p.Leader || float64(counts[v]) >= mean {
				continue
			}
			st, ok := d.Stores[v]
			if !ok || st.StateAt(now, s.cfg.Timeouts) != StoreUp {
				continue
			}
			if budget[v] >= s.cfg.MaxOpsPerStore {
				continue
			}
			budget[v]++
			return []*rpc.Operator{{
				Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: pid,
				Target: v, ConfVer: p.ConfVer,
			}}
		}
	}
	return nil
}

func sortedPartitions(d *Directory) []uint32 {
	out := make([]uint32, 0, len(d.Partitions))
	for id := range d.Partitions {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func sortedStores(d *Directory) []uint64 {
	out := make([]uint64, 0, len(d.Stores))
	for id := range d.Stores {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// RetireDue lists, in id order, the stores that have been StoreDown for
// longer than StoreRetireAfter, for a leader in term, and that hold
// nothing: silent for the down timeout (Timeouts.Down) and then
// StoreRetireAfter more. PD's leader retires each through the RetireStore
// command (see Server.StoreHeartbeat), which applies only if no heartbeat
// has landed since. A retired id is refused for good, and nothing places a
// replica on it.
//
// A store still a voter or a learner of any partition in d, or the target
// of an add under way here (whose placeholder it holds), is never listed,
// however long it has been down: its copies may be the only ones left -- a
// maintenance window that outlasts the timer takes down two stores of
// three, say -- and retiring it would make losing them permanent. It stays
// Down, which is never a target, until repair has moved everything off it
// (see heldStoresLocked), and is retired then. An operator who knows it
// will never come back retires it by hand (Server.ForceRetireStore).
//
// A store an operator is draining (Explicit Offline) is never Down, so
// never retired from under the drain; one already retired is not listed
// again.
//
// Silence is counted from no earlier than this leadership's first call.
// A heartbeat's age in the directory says nothing about a store while
// no PD was leading to hear it: after a PD outage longer than the
// timeout, every store would look dead to the first heartbeat in, and
// retirement cannot be undone.
func (s *Scheduler) RetireDue(d *Directory, now time.Time, term uint64) []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retireTerm != term {
		s.retireTerm, s.retireSince = term, now
		clear(s.retireHeld)
	}
	since := s.retireSince
	held := s.heldStoresLocked(d)
	var out []uint64
	for _, id := range sortedStores(d) {
		st := d.Stores[id]
		if st.StateAt(now, s.cfg.Timeouts) != StoreDown {
			continue
		}
		heard := st.LastHeartbeat
		if since.After(heard) {
			heard = since
		}
		if now.Sub(heard) < s.cfg.Timeouts.Down+s.cfg.StoreRetireAfter {
			continue
		}
		if pids := held[id]; len(pids) > 0 {
			if !slices.Equal(s.retireHeld[id], pids) {
				s.retireHeld[id] = pids
				log.Printf("pd: store %d has been down for longer than %v, but is still a replica of partitions %v; "+
					"not retired until they are repaired off it", id, s.cfg.Timeouts.Down+s.cfg.StoreRetireAfter, pids)
			}
			continue
		}
		delete(s.retireHeld, id)
		out = append(out, id)
	}
	return out
}

// heldStoresLocked is, per store, the partitions in d it is a voter or a
// learner of, or is the target of an add under way for, in id order.
// Caller holds mu.
func (s *Scheduler) heldStoresLocked(d *Directory) map[uint64][]uint32 {
	held := map[uint64][]uint32{}
	for _, pid := range sortedPartitions(d) {
		p := d.Partitions[pid]
		for _, id := range slices.Concat(p.Voters, p.Learners) {
			if !slices.Contains(held[id], pid) {
				held[id] = append(held[id], pid)
			}
		}
		if a, ok := s.pending[pid]; ok && !slices.Contains(held[a.target], pid) {
			held[a.target] = append(held[a.target], pid)
		}
	}
	return held
}

// HeldPartitions is the partitions in d that store is a voter or a learner
// of, or the target of an add under way for, in id order.
func (s *Scheduler) HeldPartitions(d *Directory, store uint64) []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heldStoresLocked(d)[store]
}

package pd

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"triegraph/internal/rpc"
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
}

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
	return &Scheduler{cfg: cfg.withDefaults(), inflight: map[uint32]inflightOp{}}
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
	return &rpc.Operator{
		Kind: rpc.Operator_MERGE, PartitionId: into.ID,
		Source: uint64(from.ID), ConfVer: into.ConfVer, Target: into.Leader,
	}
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
		if f.delivered || executorFor(f.op, d) != store {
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
// who was asked.
func executorFor(op *rpc.Operator, d *Directory) uint64 {
	p, ok := d.Partitions[op.GetPartitionId()]
	if !ok {
		return 0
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
		ops = append(ops, s.planLeaderBalanceLocked(d, now, budget)...)
	}
	for _, op := range ops {
		s.holdLocked(op, inflightOp{op: op, issued: now})
	}
	return ops
}

func (s *Scheduler) planReplicaCountLocked(d *Directory, now time.Time, budget map[uint64]int) []*rpc.Operator {
	var ops []*rpc.Operator
	for _, pid := range sortedPartitions(d) {
		if _, busy := s.inflight[pid]; busy {
			continue
		}
		p := d.Partitions[pid]
		healthy := 0
		for _, v := range p.Voters {
			if slices.Contains(p.StoppedReplicas, v) {
				continue // its store is up; the replica is not
			}
			if st, ok := d.Stores[v]; ok && actionable(st.StateAt(now, s.cfg.Timeouts)) == liveVoter {
				healthy++
			}
		}
		switch {
		case healthy < s.cfg.Replicas:
			tgt := s.pickTargetLocked(d, p, now, budget)
			if tgt == 0 {
				continue
			}
			budget[tgt]++
			ops = append(ops, &rpc.Operator{
				Kind: rpc.Operator_ADD_REPLICA, PartitionId: pid,
				Target: tgt, ConfVer: p.ConfVer,
			})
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
		}
	}
	return ops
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
// not already hold one, with the most free capacity.
func (s *Scheduler) pickTargetLocked(d *Directory, p PartitionMeta, now time.Time, budget map[uint64]int) uint64 {
	var best uint64
	var bestFree uint64
	for _, id := range sortedStores(d) {
		st := d.Stores[id]
		if st.StateAt(now, s.cfg.Timeouts) != StoreUp {
			continue
		}
		if p.HasVoter(id) {
			continue
		}
		if budget[id] >= s.cfg.MaxOpsPerStore {
			continue
		}
		if best == 0 || st.Available > bestFree {
			best, bestFree = id, st.Available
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
// longer than StoreRetireAfter, for a leader in term: silent for the down
// timeout (Timeouts.Down) and then StoreRetireAfter more. PD's leader
// retires each through the RetireStore command (see Server.StoreHeartbeat),
// which applies only if no heartbeat has landed since. A retired id is
// refused for good, and nothing places a replica on it.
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
	if s.retireTerm != term {
		s.retireTerm, s.retireSince = term, now
	}
	since := s.retireSince
	s.mu.Unlock()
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
		out = append(out, id)
	}
	return out
}

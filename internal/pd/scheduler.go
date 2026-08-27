package pd

import (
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
	// SplitSize and MergeSize are the partition sizing thresholds
	// (spec §13: 16 GiB / 4 GiB). 0 disables the policy.
	SplitSize uint64
	MergeSize uint64
	Timeouts  Timeouts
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
	if c.SplitSize == 0 {
		c.SplitSize = 16 << 30 // spec §13 partition.split_size
	}
	if c.MergeSize == 0 {
		c.MergeSize = 4 << 30 // spec §13 partition.merge_size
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
	inflight map[uint32]*rpc.Operator
}

func NewScheduler(cfg SchedulerConfig) *Scheduler {
	return &Scheduler{cfg: cfg.withDefaults(), inflight: map[uint32]*rpc.Operator{}}
}

// Ack marks a partition's operator complete, freeing its slot.
func (s *Scheduler) Ack(pid uint32) {
	s.mu.Lock()
	delete(s.inflight, pid)
	s.mu.Unlock()
}

// OperatorsFor returns the operators addressed to one store.
func (s *Scheduler) OperatorsFor(store uint64, d *Directory, now time.Time) []*rpc.Operator {
	var out []*rpc.Operator
	for _, op := range s.Plan(d, now) {
		if op.GetTarget() == store || d.Partitions[op.GetPartitionId()].HasVoter(store) {
			out = append(out, op)
		}
	}
	return out
}

// Plan runs the policy chain and records what it issued.
//
// The chain order is the policy (spec §6.5): replica-count correctness is a
// DURABILITY problem and outranks balance, which is a tidiness one.
func (s *Scheduler) Plan(d *Directory, now time.Time) []*rpc.Operator {
	s.mu.Lock()
	defer s.mu.Unlock()

	budget := map[uint64]int{}
	for _, op := range s.inflight {
		budget[op.GetTarget()]++
	}

	// The chain order IS the policy (spec §6.5). Replica-count correctness
	// is a durability problem and outranks sizing; sizing outranks balance,
	// which is only tidiness. Each step runs only if nothing more urgent
	// was found — mixing them lets a cheap transfer consume the budget an
	// urgent repair needed.
	var ops []*rpc.Operator
	ops = append(ops, s.planReplicaCountLocked(d, now, budget)...)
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
		s.inflight[op.GetPartitionId()] = op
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
		score := 3 // unknown store: drop it first
		if ok {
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
	mean := float64(len(d.Partitions)) / float64(len(d.Stores))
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

package pd

import (
	"cmp"
	"log"
	"maps"
	"slices"
	"time"

	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// MoveBackHold is how long a partition a rebalance moved off a store is
// not moved back onto it. A move already narrows the gap it closes (see
// planReplicaBalanceLocked), which in a cluster whose sizes stand still
// is enough never to undo one; sizes move with every write, and this is
// what keeps a partition near the margin from going back and forth with
// them.
const MoveBackHold = 30 * time.Minute

// movedOff is a rebalance move's source, and when it began.
type movedOff struct {
	store uint64
	at    time.Time
}

// planReplicaBalanceLocked moves a replica off the fullest store onto an
// emptier one, by data size (design §6). Caller holds mu.
//
// A store's score is the leader-reported bytes of the partitions it votes
// in; only stores that are Up and not retired take part. It acts when a
// store's score is further than ReplicaImbalance from the mean, above it
// or below: it moves one partition from the fullest store to the
// emptiest that will take one, where either is that far out -- the
// largest partition smaller than the gap between the two that leaves the
// target within the limit above the mean. A move is an add whose source is
// that store (see addIntent), so it runs the learner-first sequence, and
// the source is removed only once the target votes.
//
// Moving b bytes from a store at S to one at T, with b < S-T, lowers the
// sum of the squared scores by 2b(S-T-b): every move does, so with sizes
// standing still no sequence of moves comes back to where it was, and the
// planner settles. Scores count moves under way as done, so a second move
// is not planned for a gap the first closes.
//
// Durability goes first. Nothing is moved while a store is down, or
// disconnected, and not yet retired, or while a partition is short of
// healthy voters: the repair has the budget. A move never takes a
// store's last operator slot, so a repair that begins while moves are
// under way has one.
func (s *Scheduler) planReplicaBalanceLocked(d *Directory, now time.Time, budget map[uint64]int) []*rpc.Operator {
	if s.cfg.ReplicaImbalance <= 0 {
		return nil
	}
	for pid, m := range s.movedOff {
		if _, ok := d.Partitions[pid]; !ok || now.Sub(m.at) >= MoveBackHold {
			delete(s.movedOff, pid)
		}
	}
	// A store's moves are capped below its operator budget, so one slot
	// is always a repair's.
	perStore := min(s.cfg.MaxMovesPerStore, s.cfg.MaxOpsPerStore-1)
	if perStore <= 0 || !s.wholeLocked(d, now) {
		return nil
	}

	score := map[uint64]uint64{}
	for id, st := range d.Stores {
		if st.Explicit != StoreTombstone && st.StateAt(now, s.cfg.Timeouts) == StoreUp {
			score[id] = 0
		}
	}
	if len(score) < 2 {
		return nil
	}
	add := func(id uint64, b uint64) {
		if v, ok := score[id]; ok {
			score[id] = v + b
		}
	}
	sub := func(id uint64, b uint64) {
		if v, ok := score[id]; ok {
			score[id] = v - min(v, b)
		}
	}
	for _, p := range d.Partitions {
		for _, v := range p.Voters {
			add(v, sizeOf(d, p))
		}
	}

	// Moves under way: each store's share, and the scores as they will be.
	touched := map[uint64]int{}
	under := 0
	for pid, a := range s.pending {
		if a.source == 0 {
			continue
		}
		under++
		touched[a.source]++
		touched[a.target]++
		p := d.Partitions[pid]
		if !p.HasVoter(a.target) {
			add(a.target, sizeOf(d, p))
		}
		if p.HasVoter(a.source) {
			sub(a.source, sizeOf(d, p))
		}
	}
	// A removal in flight for a partition with no move under way -- an
	// excess voter trimmed -- counts as one until its store is gone.
	for pid, f := range s.inflight {
		if _, ok := s.pending[pid]; ok || f.op.GetPartitionId() != pid {
			continue
		}
		var gone uint64
		switch f.op.GetKind() {
		case rpc.Operator_REMOVE_REPLICA:
			gone = f.op.GetTarget()
		case rpc.Operator_MOVE_REPLICA:
			gone = f.op.GetSource()
			touched[f.op.GetTarget()]++
		default:
			continue
		}
		p := d.Partitions[pid]
		if !p.HasVoter(gone) {
			continue
		}
		under++
		touched[gone]++
		sub(gone, sizeOf(d, p))
	}
	if under >= s.cfg.MaxMoves {
		return nil
	}

	var sum uint64
	for _, v := range score {
		sum += v
	}
	mean := float64(sum) / float64(len(score))
	limit, low := mean*(1+s.cfg.ReplicaImbalance), mean*(1-s.cfg.ReplicaImbalance)

	stores := make([]uint64, 0, len(score))
	for id := range score {
		stores = append(stores, id)
	}
	// Sources fullest first; targets emptiest first, the one with the most
	// room breaking a tie. Ids break the rest, so a plan is repeatable.
	sources := slices.Clone(stores)
	slices.SortFunc(sources, func(a, b uint64) int {
		return cmp.Or(cmp.Compare(score[b], score[a]), cmp.Compare(a, b))
	})
	targets := slices.Clone(stores)
	slices.SortFunc(targets, func(a, b uint64) int {
		return cmp.Or(cmp.Compare(score[a], score[b]),
			cmp.Compare(d.Stores[b].Available, d.Stores[a].Available), cmp.Compare(a, b))
	})
	adds := s.addsPerTargetLocked(d)
	for _, src := range sources {
		if touched[src] >= perStore {
			continue
		}
		for _, tgt := range targets {
			if score[tgt] >= score[src] {
				break
			}
			// A pair is out of balance when its source is over the limit
			// or its target under the mean by as much.
			if float64(score[src]) <= limit && float64(score[tgt]) >= low {
				continue
			}
			if tgt == src || touched[tgt] >= perStore || budget[tgt] >= s.cfg.MaxOpsPerStore-1 ||
				adds[tgt] >= s.cfg.MaxAddsPerStore {
				continue
			}
			p, ok := s.pickMoveLocked(d, now, src, tgt, score[src]-score[tgt], limit-float64(score[tgt]))
			if !ok {
				continue
			}
			if p.Leader == src {
				// Its leadership goes first; the move follows from a
				// follower, on a later plan.
				if op := s.transferOffLocked(d, p, src, now, budget); op != nil {
					return []*rpc.Operator{op}
				}
				continue
			}
			a := addIntent{target: tgt, source: src, started: now, confVer: p.ConfVer}
			s.movedOff[p.ID] = movedOff{store: src, at: now}
			op := s.addStepLocked(d, p, tgt)
			startedLearnerLocked(&a, op, now)
			s.pending[p.ID] = a
			if op == nil {
				return nil
			}
			budget[tgt]++
			return []*rpc.Operator{op}
		}
	}
	return nil
}

// wholeLocked reports whether the cluster has nothing to repair: every
// store not retired, nor drained, is Up, and every partition has its
// voters, all serving, and no add under way to restore one. Caller holds
// mu.
func (s *Scheduler) wholeLocked(d *Directory, now time.Time) bool {
	for _, st := range d.Stores {
		switch st.StateAt(now, s.cfg.Timeouts) {
		case StoreUp, StoreTombstone, StoreOffline:
		default:
			return false
		}
	}
	for _, p := range d.Partitions {
		if len(p.StoppedReplicas) > 0 || s.healthyLocked(d, p, now) < s.cfg.Replicas {
			return false
		}
	}
	for _, a := range s.pending {
		if a.source == 0 {
			return false
		}
	}
	return true
}

// pickMoveLocked chooses the partition to move from src to tgt: the
// largest smaller than gap, the two stores' difference, that leaves tgt
// no more than room under the limit -- and of those, one src does not
// lead if there is one. Caller holds mu.
//
// Only a partition whose voters are all serving and number Replicas, with
// nothing in flight or under way for it, of a size its leader reports;
// and never onto a store that holds or is getting a replica of it, has
// too little free space for its copy, was avoided for it by an abandoned
// add, or that it left within MoveBackHold.
func (s *Scheduler) pickMoveLocked(d *Directory, now time.Time, src, tgt, gap uint64, room float64) (PartitionMeta, bool) {
	st := d.Stores[tgt]
	var best, bestLed PartitionMeta
	var bestB, bestLedB uint64
	for _, pid := range sortedPartitions(d) {
		p := d.Partitions[pid]
		b := sizeOf(d, p)
		if b == 0 || b >= gap || float64(b) > room || !p.HasVoter(src) {
			continue
		}
		if _, busy := s.inflight[pid]; busy {
			continue
		}
		if _, adding := s.pending[pid]; adding {
			continue
		}
		if len(p.Voters) != s.cfg.Replicas || s.healthyLocked(d, p, now) < len(p.Voters) {
			continue
		}
		if p.HasVoter(tgt) || p.HasLearner(tgt) || slices.Contains(st.Placeholders, pid) ||
			slices.Contains(st.Filled, pid) || s.avoidedLocked(d, pid, tgt, now) {
			continue
		}
		// A store that reports no capacity reports nothing about its
		// space; one that does must have room for the copy and its
		// install: twice its size, and never less than the margin the
		// store itself keeps when it takes a copy, or it refuses it.
		if st.Capacity > 0 && st.Available < max(2*b, b+snapfile.Margin(b)) {
			continue
		}
		if m, ok := s.movedOff[pid]; ok && m.store == tgt {
			continue
		}
		if p.Leader == src {
			if b > bestLedB {
				bestLed, bestLedB = p, b
			}
		} else if b > bestB {
			best, bestB = p, b
		}
	}
	switch {
	case bestB > 0:
		return best, true
	case bestLedB > 0:
		return bestLed, true
	}
	return PartitionMeta{}, false
}

// transferOffLocked is the TRANSFER_LEADER that takes p's leadership off
// src, to the Up voter leading the fewest partitions, or nil when none can
// take it now. Caller holds mu.
func (s *Scheduler) transferOffLocked(d *Directory, p PartitionMeta, src uint64, now time.Time, budget map[uint64]int) *rpc.Operator {
	leads := map[uint64]int{}
	for _, q := range d.Partitions {
		leads[q.Leader]++
	}
	var to uint64
	for _, v := range p.Voters {
		st, ok := d.Stores[v]
		if v == src || !ok || st.StateAt(now, s.cfg.Timeouts) != StoreUp ||
			budget[v] >= s.cfg.MaxOpsPerStore-1 {
			continue
		}
		if to == 0 || leads[v] < leads[to] || (leads[v] == leads[to] && v < to) {
			to = v
		}
	}
	if to == 0 {
		return nil
	}
	budget[to]++
	return &rpc.Operator{
		Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: p.ID,
		Target: to, ConfVer: p.ConfVer,
	}
}

// MoveRecords is what PD's replicated move records must become to match
// the moves under way (see Directory.Moves): put, the moves this leader
// runs that d does not record, and clear, the records of moves that are
// not under way -- finished, abandoned, or of a partition merged away.
// The heartbeat proposes them before the operators it hands out leave
// PD, so a move is recorded before its first step can run.
func (s *Scheduler) MoveRecords(d *Directory) (put, clear []Move) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, pid := range slices.Sorted(maps.Keys(s.pending)) {
		a := s.pending[pid]
		if m := (Move{Partition: pid, Source: a.source, Target: a.target}); a.source != 0 && d.Moves[pid] != m {
			put = append(put, m)
		}
	}
	for _, pid := range slices.Sorted(maps.Keys(d.Moves)) {
		m := d.Moves[pid]
		if a, ok := s.pending[pid]; !ok || a.source != m.Source || a.target != m.Target {
			clear = append(clear, m)
		}
	}
	return put, clear
}

// resumeMovesLocked carries on the moves d records that this leader has
// no intent for: a move an earlier PD leader started. Its steps are
// derived from the directory like any add's (addStepLocked), so it goes on
// from wherever it is, and its source is removed once its target votes. A
// move this leader ended itself is not taken up again while its record
// waits to be cleared. Caller holds mu.
func (s *Scheduler) resumeMovesLocked(d *Directory, now time.Time) {
	for pid, m := range s.ended {
		if d.Moves[pid] != m {
			delete(s.ended, pid)
		}
	}
	for _, pid := range slices.Sorted(maps.Keys(d.Moves)) {
		m := d.Moves[pid]
		p, ok := d.Partitions[pid]
		if _, adding := s.pending[pid]; !ok || adding || s.ended[pid] == m {
			continue
		}
		log.Printf("pd: partition %d: carrying on the move of its replica on store %d to store %d", pid, m.Source, m.Target)
		s.pending[pid] = addIntent{
			target: m.Target, source: m.Source, started: now,
			confVer: p.ConfVer, learner: p.HasLearner(m.Target),
		}
		s.movedOff[pid] = movedOff{store: m.Source, at: now}
	}
}

// endAddLocked ends p's add sequence. A move's end is remembered until its
// record is cleared, so it is not resumed meanwhile. Caller holds mu.
func (s *Scheduler) endAddLocked(pid uint32) {
	if a, ok := s.pending[pid]; ok && a.source != 0 {
		s.ended[pid] = Move{Partition: pid, Source: a.source, Target: a.target}
	}
	delete(s.pending, pid)
}

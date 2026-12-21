package pd

import (
	"slices"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

const mib = uint64(1) << 20

// balanceDir is a directory of Up stores with room to spare, partitions
// whose leader is the first voter listed, and each partition's size as
// every store reports it (the scheduler reads only the leader's).
func balanceDir(now time.Time, stores []uint64, parts map[uint32][]uint64, sizes map[uint32]uint64) *Directory {
	d := NewDirectory()
	for _, id := range stores {
		d.Stores[id] = &Store{
			ID: id, LastHeartbeat: now, Capacity: 1 << 40, Available: 1 << 39,
			PartitionBytes: map[uint32]uint64{},
		}
		for pid, b := range sizes {
			d.Stores[id].PartitionBytes[pid] = b
		}
	}
	for pid, voters := range parts {
		lo := uint64(pid) * 1000
		d.Partitions[pid] = PartitionMeta{
			ID: pid, Voters: slices.Clone(voters), Leader: voters[0], ConfVer: 1,
			Range: kv.VIDRange{Lo: lo, Hi: lo + 1000},
		}
	}
	return d
}

func balancer(cfg SchedulerConfig) *Scheduler {
	cfg.Replicas, cfg.NoSplit, cfg.NoMerge = 3, true, true
	if cfg.ReplicaImbalance == 0 {
		cfg.ReplicaImbalance = DefaultReplicaImbalance
	}
	return NewScheduler(cfg)
}

// scores is each store's sum of the leader-reported bytes of the
// partitions it votes in.
func scores(d *Directory) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for id := range d.Stores {
		out[id] = 0
	}
	for _, p := range d.Partitions {
		for _, v := range p.Voters {
			out[v] += sizeOf(d, p)
		}
	}
	return out
}

// cluster plays the stores: it carries out each operator the way a store
// would, at once, and a learner's copy lands as soon as it is added --
// except on a store in noFill, which never fills one.
type cluster struct {
	s      *Scheduler
	d      *Directory
	noFill map[uint64]bool
}

func (c *cluster) apply(op *rpc.Operator) {
	pid, tgt := op.GetPartitionId(), op.GetTarget()
	p := c.d.Partitions[pid]
	drop := func(id uint64) {
		st := c.d.Stores[id]
		st.Placeholders = slices.DeleteFunc(st.Placeholders, func(x uint32) bool { return x == pid })
		st.Filled = slices.DeleteFunc(st.Filled, func(x uint32) bool { return x == pid })
	}
	without := func(ids []uint64, id uint64) []uint64 {
		return slices.DeleteFunc(slices.Clone(ids), func(x uint64) bool { return x == id })
	}
	switch op.GetKind() {
	case rpc.Operator_CREATE_REPLICA:
		c.d.Stores[tgt].Placeholders = append(c.d.Stores[tgt].Placeholders, pid)
	case rpc.Operator_ADD_LEARNER:
		p.Learners = append(p.Learners, tgt)
		p.ConfVer++
		if !c.noFill[tgt] {
			drop(tgt)
			c.d.Stores[tgt].Filled = append(c.d.Stores[tgt].Filled, pid)
			c.s.ObserveProgress(pid, 100, map[uint64]uint64{tgt: 100})
		}
	case rpc.Operator_ADD_REPLICA:
		p.Learners = without(p.Learners, tgt)
		p.Voters = append(p.Voters, tgt)
		p.ConfVer++
	case rpc.Operator_REMOVE_REPLICA:
		p.Voters = without(p.Voters, tgt)
		if p.Leader == tgt {
			p.Leader = p.Voters[0]
		}
		p.ConfVer++
		drop(tgt)
	case rpc.Operator_MOVE_REPLICA:
		p.Leader = tgt
		p.Voters = without(p.Voters, op.GetSource())
		p.ConfVer++
		drop(op.GetSource())
	case rpc.Operator_REMOVE_LEARNER:
		p.Learners = without(p.Learners, tgt)
		p.ConfVer++
		drop(tgt)
	case rpc.Operator_TRANSFER_LEADER:
		p.Leader = tgt
	}
	c.d.Partitions[pid] = p
}

// tick heartbeats every store at now and plans once.
func (c *cluster) tick(now time.Time) []*rpc.Operator {
	for _, st := range c.d.Stores {
		st.LastHeartbeat = now
	}
	return c.s.Plan(c.d, now)
}

// moves counts the rebalance moves under way, and each store's share.
func moves(s *Scheduler) (int, map[uint64]int) {
	per := map[uint64]int{}
	n := 0
	for _, a := range s.pending {
		if a.source == 0 {
			continue
		}
		n++
		per[a.source]++
		per[a.target]++
	}
	return n, per
}

// Three loaded stores and an empty one: the fullest store's largest
// partition that narrows the gap, and not led there, starts moving to the
// empty store, as an add whose source is the full store.
func TestBalanceMovesTowardTheEmptyStore(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{2, 1, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	s := balancer(SchedulerConfig{})
	d := balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)

	// Scores 2100, 2100, 2100, 0 MiB: the mean is 1575 and the limit 1890,
	// so 600 MiB to store 4 narrows the gap and leaves it under the limit.
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA ||
		ops[0].GetPartitionId() != 6 || ops[0].GetTarget() != 4 {
		t.Fatalf("ops = %v, want CREATE_REPLICA of partition 6 on store 4", ops)
	}
	if a := s.pending[6]; a.target != 4 || a.source != 1 {
		t.Fatalf("intent = %+v, want a move from store 1 to store 4", a)
	}

	// Carried out, the moves end with store 4 within the limit of the mean.
	c := &cluster{s: s, d: d}
	for _, op := range ops {
		c.apply(op)
	}
	for range 200 {
		now = now.Add(time.Second)
		for _, op := range c.tick(now) {
			c.apply(op)
		}
	}
	sc := scores(d)
	if sc[4] == 0 {
		t.Fatalf("scores = %v: nothing reached store 4", sc)
	}
	assertBalanced(t, sc)
	for pid, p := range d.Partitions {
		if len(p.Voters) != 3 || len(p.Learners) != 0 {
			t.Errorf("partition %d ended with voters %v, learners %v", pid, p.Voters, p.Learners)
		}
	}
}

func assertBalanced(t *testing.T, sc map[uint64]uint64) {
	t.Helper()
	var sum, top uint64
	bottom := ^uint64(0)
	for _, v := range sc {
		sum += v
		top, bottom = max(top, v), min(bottom, v)
	}
	mean := float64(sum) / float64(len(sc))
	if float64(top) > mean*(1+DefaultReplicaImbalance) || float64(bottom) < mean*(1-DefaultReplicaImbalance) {
		t.Errorf("scores = %v: not all within %.0f%% of the mean %.0f", sc, DefaultReplicaImbalance*100, mean)
	}
}

// A store far below the mean is filled even when none is far above it:
// the cluster is out of balance either way.
func TestBalanceFillsAStoreFarBelowTheMean(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	// Stores 1-4 hold 7 partitions each and store 5 holds 2, all 100 MiB:
	// the mean is 6, so the fullest is inside the limit of 7.2 and store 5
	// far under the 4.8 below it.
	combos := [][]uint64{{1, 2, 3}, {2, 3, 4}, {3, 4, 1}, {4, 1, 2}}
	parts := map[uint32][]uint64{9: {1, 2, 5}, 10: {3, 4, 5}}
	sizes := map[uint32]uint64{9: 100 * mib, 10: 100 * mib}
	for pid := uint32(1); pid <= 8; pid++ {
		parts[pid] = combos[pid%4]
		sizes[pid] = 100 * mib
	}
	s := balancer(SchedulerConfig{})
	d := balanceDir(now, []uint64{1, 2, 3, 4, 5}, parts, sizes)
	c := &cluster{s: s, d: d}
	ops := c.tick(now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA || ops[0].GetTarget() != 5 {
		t.Fatalf("ops = %v, want CREATE_REPLICA on store 5", ops)
	}
	for range 200 {
		for _, op := range ops {
			c.apply(op)
		}
		now = now.Add(time.Second)
		ops = c.tick(now)
	}
	assertBalanced(t, scores(d))
}

// When the fullest store leads every partition it could give up, its
// leadership goes first; the move follows from a follower.
func TestBalanceTransfersLeadershipBeforeMovingALeader(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{1, 2, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	s := balancer(SchedulerConfig{})
	d := balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)

	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_TRANSFER_LEADER ||
		ops[0].GetPartitionId() != 6 || ops[0].GetTarget() == 1 || ops[0].GetTarget() == 4 {
		t.Fatalf("ops = %v, want TRANSFER_LEADER of partition 6 off store 1", ops)
	}
	if len(s.pending) != 0 {
		t.Fatalf("a move began before its leader moved: %+v", s.pending)
	}
	c := &cluster{s: s, d: d}
	c.apply(ops[0])
	ops = c.tick(now.Add(time.Second))
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA ||
		ops[0].GetPartitionId() != 6 || ops[0].GetTarget() != 4 {
		t.Fatalf("ops = %v, want CREATE_REPLICA of partition 6 on store 4", ops)
	}
	if a := s.pending[6]; a.source != 1 {
		t.Fatalf("intent = %+v, want a move from store 1", a)
	}
}

// Within ReplicaImbalance of the mean, nothing moves, however long PD
// looks.
func TestBalanceDoesNotMoveWithinThreshold(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	// Scores 330, 330, 300, 330 MiB: the mean is 322.5, the limit 387.
	parts := map[uint32][]uint64{1: {1, 2, 3}, 2: {2, 3, 4}, 3: {3, 4, 1}, 4: {4, 1, 2}}
	sizes := map[uint32]uint64{1: 100 * mib, 2: 100 * mib, 3: 100 * mib, 4: 130 * mib}
	s := balancer(SchedulerConfig{})
	c := &cluster{s: s, d: balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)}
	for i := range 500 {
		now = now.Add(time.Second)
		if ops := c.tick(now); len(ops) != 0 {
			t.Fatalf("plan %d: ops = %v in a balanced cluster", i, ops)
		}
	}
}

// A partition as big as the gap does not narrow it: moved, it would only
// swap which store is the fullest.
func TestBalanceNeverMovesAPartitionThatWouldNotNarrowTheGap(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := balancer(SchedulerConfig{})
	c := &cluster{s: s, d: balanceDir(now, []uint64{1, 2, 3, 4},
		map[uint32][]uint64{1: {1, 2, 3}}, map[uint32]uint64{1: 1000 * mib})}
	for i := range 100 {
		now = now.Add(time.Second)
		if ops := c.tick(now); len(ops) != 0 {
			t.Fatalf("plan %d: ops = %v", i, ops)
		}
	}
}

// Moves carried out one plan after another converge, and no partition
// goes back to a store it has just left.
func TestBalanceNeverFlaps(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 24; pid++ {
		// Every partition on stores 1-3 and a few on 4; 5 and 6 empty.
		voters := []uint64{uint64(pid%3) + 1, uint64((pid+1)%3) + 1, uint64((pid+2)%3) + 1}
		if pid%4 == 0 {
			voters[2] = 4
		}
		parts[pid] = voters
		sizes[pid] = (uint64(pid*37%23) + 3) * 10 * mib
	}
	s := balancer(SchedulerConfig{})
	d := balanceDir(now, []uint64{1, 2, 3, 4, 5, 6}, parts, sizes)
	c := &cluster{s: s, d: d}

	type left struct {
		pid   uint32
		store uint64
	}
	leftAt := map[left]int{}
	quiet, moved := 0, 0
	for plan := range 1000 {
		now = now.Add(time.Second)
		ops := c.tick(now)
		if len(ops) == 0 {
			quiet++
		} else {
			quiet = 0
		}
		for _, op := range ops {
			switch op.GetKind() {
			case rpc.Operator_CREATE_REPLICA:
				moved++
				if at, ok := leftAt[left{op.GetPartitionId(), op.GetTarget()}]; ok && plan-at <= 20 {
					t.Fatalf("plan %d: partition %d moves back to store %d, which it left at plan %d",
						plan, op.GetPartitionId(), op.GetTarget(), at)
				}
			case rpc.Operator_REMOVE_REPLICA:
				leftAt[left{op.GetPartitionId(), op.GetTarget()}] = plan
			case rpc.Operator_MOVE_REPLICA:
				leftAt[left{op.GetPartitionId(), op.GetSource()}] = plan
			}
			c.apply(op)
		}
	}
	if moved == 0 {
		t.Fatal("nothing moved; the fixture does not exercise balancing")
	}
	if quiet < 500 {
		t.Errorf("still planning %d plans from the end, after %d moves", 1000-quiet, moved)
	}
	assertBalanced(t, scores(d))
	t.Logf("%d moves; scores %v", moved, scores(d))
}

// No store takes part in more than MaxMovesPerStore moves at once, and
// the cluster in no more than MaxMoves, however many plans run while they
// are under way.
func TestBalanceRespectsPerStoreLimit(t *testing.T) {
	for _, maxMoves := range []int{0, 10} {
		now := time.UnixMilli(1_800_000_000_000)
		parts := map[uint32][]uint64{}
		sizes := map[uint32]uint64{}
		for pid := uint32(1); pid <= 6; pid++ {
			parts[pid] = []uint64{3, 1, 2}
			sizes[pid] = uint64(pid) * 100 * mib
		}
		s := balancer(SchedulerConfig{MaxMoves: maxMoves})
		d := balanceDir(now, []uint64{1, 2, 3, 4, 5}, parts, sizes)
		for i := range 20 {
			now = now.Add(time.Second)
			s.Plan(d, now) // nothing is carried out: every move stays under way
			n, per := moves(s)
			for id, k := range per {
				if k > s.cfg.MaxMovesPerStore {
					t.Fatalf("MaxMoves %d, plan %d: store %d is in %d moves, over %d",
						maxMoves, i, id, k, s.cfg.MaxMovesPerStore)
				}
			}
			if n > s.cfg.MaxMoves {
				t.Fatalf("MaxMoves %d, plan %d: %d moves under way", maxMoves, i, n)
			}
		}
		// Two moves can run: 1 to 4 and 2 to 5. With no limit across the
		// cluster, the per-store one still stops a third.
		if n, _ := moves(s); n != 2 {
			t.Errorf("MaxMoves %d: %d moves under way, want 2", maxMoves, n)
		}
	}
}

// ReplicaImbalance 0 switches rebalancing off.
func TestBalanceDisabledAtZero(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{2, 1, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true})
	c := &cluster{s: s, d: balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)}
	for i := range 50 {
		now = now.Add(time.Second)
		if ops := c.tick(now); len(ops) != 0 {
			t.Fatalf("plan %d: ops = %v with rebalancing off", i, ops)
		}
	}
}

// Repair comes first: while a store is down and not yet retired, or a
// partition is short of voters, nothing is moved for balance.
func TestBalanceWaitsForRepair(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{2, 1, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	s := balancer(SchedulerConfig{})
	d := balanceDir(now, []uint64{1, 2, 3, 4, 5}, parts, sizes)
	// Store 5 holds nothing, and is down.
	d.Stores[5].LastHeartbeat = now.Add(-DefaultTimeouts().Down - time.Minute)
	plan := func() []*rpc.Operator {
		now = now.Add(time.Second)
		for id, st := range d.Stores {
			if id != 5 {
				st.LastHeartbeat = now
			}
		}
		return s.Plan(d, now)
	}
	for range 20 {
		plan()
		if n, _ := moves(s); n != 0 {
			t.Fatalf("a move began while store 5 is down: %+v", s.pending)
		}
	}
	// Short of a voter, partition 7 is repaired; nothing else moves.
	d.Stores[5].Explicit = StoreTombstone
	d.Partitions[7] = PartitionMeta{ID: 7, Voters: []uint64{1, 2}, Leader: 1, ConfVer: 1, Range: kv.VIDRange{Lo: 9000, Hi: 9100}}
	ops := plan()
	if len(ops) != 1 || ops[0].GetPartitionId() != 7 {
		t.Fatalf("ops = %v, want the repair of partition 7 alone", ops)
	}
	for range 20 {
		plan()
		if n, _ := moves(s); n != 0 {
			t.Fatalf("a move began while partition 7 is short of a voter: %+v", s.pending)
		}
	}
	// Repaired, the balance starts.
	delete(s.pending, 7)
	s.inflight = map[uint32]inflightOp{}
	d.Partitions[7] = PartitionMeta{ID: 7, Voters: []uint64{1, 2, 4}, Leader: 1, ConfVer: 3, Range: kv.VIDRange{Lo: 9000, Hi: 9100}}
	plan()
	if n, _ := moves(s); n != 1 {
		t.Fatalf("no move began once the cluster was whole: %+v", s.pending)
	}
}

// A target that cannot take the copy -- its store reports too little free
// space -- abandons the move by the add's timeout, and the next move goes
// to another store.
//
// PD only: the store here is played by cluster, which never fills store 4.
// That a real receiver refuses a copy its disk cannot hold is covered by
// the snapshot tests: TestTooLittleDiskRefusesBeforeAnyChunk (internal/rpc)
// and TestACopyIsRefusedUpFrontWhenTheDiskIsShort (internal/cluster).
func TestAFullTargetIsAbandonedForAnother(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{2, 1, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	// One move at a time, so the next is the one that replaces it.
	s := balancer(SchedulerConfig{AddTimeout: time.Minute, MaxMoves: 1})
	d := balanceDir(now, []uint64{1, 2, 3, 4, 5}, parts, sizes)
	d.Stores[5].Available = 1 << 38 // store 4 has more room, so is chosen first
	c := &cluster{s: s, d: d, noFill: map[uint64]bool{4: true}}

	ops := c.tick(now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA || ops[0].GetTarget() != 4 {
		t.Fatalf("ops = %v, want CREATE_REPLICA on store 4", ops)
	}
	pid := ops[0].GetPartitionId()
	c.apply(ops[0])
	now = now.Add(time.Second)
	ops = c.tick(now)
	wantOp(t, ops, rpc.Operator_ADD_LEARNER, 4, 1)
	c.apply(ops[0])
	// Store 4 refuses the copy for lack of space, and says so.
	d.Stores[4].Available = 10 * mib
	var removed bool
	for range 90 {
		now = now.Add(time.Second)
		for _, op := range c.tick(now) {
			if op.GetKind() == rpc.Operator_CREATE_REPLICA {
				if op.GetTarget() == 4 {
					t.Fatalf("store 4, with too little room, was chosen again: %v", op)
				}
				if !removed {
					t.Fatalf("a move to store %d began before the one to store 4 was abandoned", op.GetTarget())
				}
				if op.GetTarget() != 5 {
					t.Fatalf("CREATE_REPLICA on store %d, want 5", op.GetTarget())
				}
				return
			}
			if op.GetKind() == rpc.Operator_REMOVE_LEARNER && op.GetTarget() == 4 && op.GetPartitionId() == pid {
				removed = true
			}
			c.apply(op)
		}
	}
	t.Fatalf("no move began on store 5 (abandoned: %v); pending %+v", removed, s.pending)
}

// record does what PD's heartbeat does after each plan: it writes the
// scheduler's move records into the replicated directory.
func (c *cluster) record() {
	puts, clears := c.s.MoveRecords(c.d)
	for _, m := range puts {
		c.d.Moves[m.Partition] = m
	}
	for _, m := range clears {
		if c.d.Moves[m.Partition] == m {
			delete(c.d.Moves, m.Partition)
		}
	}
}

// A move survives a PD leader change at any step: the new leader carries
// it on from the replicated record, source included, to the end -- the
// target votes, the source is gone, and no learner is left behind.
func TestAMoveSurvivesAPDLeaderChange(t *testing.T) {
	// The leader changes after each step in turn: after the placeholder,
	// after the learner, and after the promotion.
	for change := 1; change <= 3; change++ {
		now := time.UnixMilli(1_800_000_000_000)
		parts := map[uint32][]uint64{}
		sizes := map[uint32]uint64{}
		for pid := uint32(1); pid <= 6; pid++ {
			parts[pid] = []uint64{2, 1, 3}
			sizes[pid] = uint64(pid) * 100 * mib
		}
		d := balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)
		c := &cluster{s: balancer(SchedulerConfig{}), d: d}
		c.s.Lead(1)
		ops := c.tick(now)
		c.record()
		if len(ops) != 1 || ops[0].GetPartitionId() != 6 || ops[0].GetTarget() != 4 {
			t.Fatalf("ops = %v, want the move of partition 6 to store 4", ops)
		}
		if got := d.Moves[6]; got != (Move{Partition: 6, Source: 1, Target: 4}) {
			t.Fatalf("Moves[6] = %+v, want the move from 1 to 4 recorded", got)
		}
		for step := 1; step <= change; step++ {
			for _, op := range ops {
				c.apply(op)
			}
			now = now.Add(time.Second)
			ops = c.tick(now)
			c.record()
		}
		// A new leader: what the old one had issued is lost with it, and
		// it plans afresh -- a new scheduler, as a failover builds one.
		c.s = balancer(SchedulerConfig{})
		c.s.Lead(2)
		c.s.ObserveProgress(6, 100, map[uint64]uint64{4: 100})
		for range 30 {
			now = now.Add(time.Second)
			ops = c.tick(now)
			c.record()
			for _, op := range ops {
				if op.GetKind() == rpc.Operator_CREATE_REPLICA && op.GetPartitionId() != 6 {
					continue // a later move; the one under test is done
				}
				c.apply(op)
			}
		}
		p := d.Partitions[6]
		if !p.HasVoter(4) || p.HasVoter(1) || len(p.Voters) != 3 || len(p.Learners) != 0 {
			t.Errorf("leader change after step %d: partition 6 voters %v, learners %v; want 4 in, 1 out, no learner",
				change, p.Voters, p.Learners)
		}
		if _, ok := d.Moves[6]; ok {
			t.Errorf("leader change after step %d: the finished move is still recorded", change)
		}
	}
}

// A new leader resumes a recorded move on its first plan whatever else that
// plan issues -- a requested operator, here -- so the record is never
// cleared for want of an intent.
func TestARecordedMoveIsResumedWhenARequestGoesFirst(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	sizes := map[uint32]uint64{}
	for pid := uint32(1); pid <= 6; pid++ {
		parts[pid] = []uint64{2, 1, 3}
		sizes[pid] = uint64(pid) * 100 * mib
	}
	d := balanceDir(now, []uint64{1, 2, 3, 4}, parts, sizes)
	m := Move{Partition: 6, Source: 1, Target: 4}
	d.Moves[6] = m
	s := balancer(SchedulerConfig{})
	if err := s.Request(rpc.Operator_MERGE, 1); err != nil {
		t.Fatal(err)
	}
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_MERGE {
		t.Fatalf("ops = %v, want the requested MERGE alone", ops)
	}
	if a, ok := s.pending[6]; !ok || a.source != 1 || a.target != 4 {
		t.Fatalf("pending[6] = %+v (%v), want the recorded move resumed", a, ok)
	}
	if _, clears := s.MoveRecords(d); len(clears) != 0 {
		t.Fatalf("clears = %v; the resumed move's record must stand", clears)
	}
}

// A source that will not leave -- its removal ordered and never done --
// is ordered out only for AddTimeout from when the target began to vote;
// then the move is given up and its record cleared.
func TestASourceThatWillNotLeaveEndsTheMove(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	d := balanceDir(now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{6: {2, 1, 3, 4}}, map[uint32]uint64{6: 100 * mib})
	m := Move{Partition: 6, Source: 1, Target: 4}
	d.Moves[6] = m
	s := balancer(SchedulerConfig{AddTimeout: 10 * time.Minute, MaxOperatorAge: time.Minute})
	start := now
	removals := 0
	for now.Sub(start) < 15*time.Minute {
		for _, st := range d.Stores {
			st.LastHeartbeat = now
		}
		for _, op := range s.Plan(d, now) {
			if op.GetKind() == rpc.Operator_REMOVE_REPLICA && op.GetTarget() == 1 {
				removals++
			}
		}
		if _, ok := s.pending[6]; !ok {
			break
		}
		now = now.Add(10 * time.Second)
	}
	if _, ok := s.pending[6]; ok {
		t.Fatalf("the move is still under way after %v", now.Sub(start))
	}
	if took := now.Sub(start); took < 10*time.Minute {
		t.Fatalf("the move was given up after %v, before AddTimeout", took)
	}
	if removals < 2 {
		t.Errorf("the source's removal was ordered %d times; a lost one must be ordered again", removals)
	}
	if _, clears := s.MoveRecords(d); !slices.Contains(clears, m) {
		t.Errorf("clears = %v, want the given-up move's record cleared", clears)
	}
}

// Neither a split nor a merge is planned for a partition with an add under
// way, a move or a repair: it would change the partition under the add.
func TestNoSplitOrMergeWhileAnAddIsUnderWay(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	for _, source := range []uint64{0, 1} {
		d := balanceDir(now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {2, 1, 3}, 2: {2, 1, 3}},
			map[uint32]uint64{1: 100, 2: 100})
		d.NextPID = 10
		// One scheduler whose threshold splits partition 1, and one whose
		// thresholds merge 1 and 2; each with the add under way.
		splitter := NewScheduler(SchedulerConfig{Replicas: 3, SplitSize: 50})
		merger := NewScheduler(SchedulerConfig{Replicas: 3})
		a := addIntent{target: 4, source: source, started: now, confVer: 1}
		splitter.pending[1], merger.pending[1] = a, a
		splitter.mu.Lock()
		split := splitter.splitOpLocked(d, d.Partitions[1])
		splitter.mu.Unlock()
		merger.mu.Lock()
		merge := merger.planMergeLocked(d)
		requested := merger.mergeOpLocked(d, d.Partitions[2])
		merger.mu.Unlock()
		if split != nil || len(merge) != 0 || requested != nil {
			t.Errorf("source %d: split %v, merge %v, requested merge %v for a partition with an add under way",
				source, split, merge, requested)
		}
	}
}

// Neither a planned nor a requested merge takes in a partition any store
// lists as a placeholder: merged away, the placeholder's range would
// overlap the acceptor's on that store and refuse its every
// CREATE_REPLICA there. A retired store's listing does not count.
func TestNoMergeOfAPartitionWithAPlaceholder(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	for _, pid := range []uint32{1, 2} {
		d := balanceDir(now, []uint64{1, 2, 3, 4}, map[uint32][]uint64{1: {2, 1, 3}, 2: {2, 1, 3}},
			map[uint32]uint64{1: 100, 2: 100})
		d.Stores[4].Placeholders = []uint32{pid}
		s := NewScheduler(SchedulerConfig{Replicas: 3})
		s.mu.Lock()
		merge := s.planMergeLocked(d)
		requested := s.mergeOpLocked(d, d.Partitions[1])
		s.mu.Unlock()
		if len(merge) != 0 || requested != nil {
			t.Errorf("placeholder of %d listed: merge %v, requested merge %v", pid, merge, requested)
		}
		d.Stores[4].Explicit = StoreTombstone
		s.mu.Lock()
		merge = s.planMergeLocked(d)
		s.mu.Unlock()
		if len(merge) != 1 {
			t.Errorf("placeholder of %d listed by a retired store: merge %v, want one", pid, merge)
		}
	}
}

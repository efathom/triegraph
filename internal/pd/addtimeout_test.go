package pd

import (
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// learnerAdded runs a repair onto store 4 (repairFixture) up to its
// learner, taking create to get the placeholder listed, and returns the
// time ADD_LEARNER was issued.
func learnerAdded(t *testing.T, s *Scheduler, d *Directory, now time.Time, create time.Duration) time.Time {
	t.Helper()
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	now = now.Add(create)
	d.Stores[4].Placeholders = []uint32{1}
	wantOp(t, heartbeat(s, d, now), rpc.Operator_ADD_LEARNER, 4, 5)
	p := d.Partitions[1]
	p.Learners, p.ConfVer = []uint64{4}, 6
	d.Partitions[1] = p
	return now
}

// abandoned reports whether a heartbeat at now abandons the add of store 4.
func abandoned(s *Scheduler, d *Directory, now time.Time) bool {
	for _, op := range heartbeat(s, d, now) {
		if op.GetKind() == rpc.Operator_REMOVE_LEARNER && op.GetTarget() == 4 {
			return true
		}
	}
	_, ok := s.pending[1]
	return !ok
}

// The add's clock runs from ADD_LEARNER, not from the intent: a placeholder
// that took most of AddTimeout to be listed still gets AddTimeout for its
// copy. A learner that then makes no progress is abandoned at AddTimeout.
func TestAStalledAddIsAbandonedAtAddTimeoutFromItsLearner(t *testing.T) {
	start := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 20 * time.Minute})
	d := repairFixture(start)
	at := learnerAdded(t, s, d, start, 15*time.Minute)
	if abandoned(s, d, at.Add(19*time.Minute)) {
		t.Fatalf("abandoned 19 minutes after ADD_LEARNER (34 after the intent), inside AddTimeout")
	}
	if !abandoned(s, d, at.Add(21*time.Minute)) {
		t.Fatalf("not abandoned 21 minutes after ADD_LEARNER with no progress")
	}
}

// The CREATE stage keeps its own bound, from the intent: a placeholder
// never listed is abandoned at AddTimeout.
func TestAnAddWhosePlaceholderNeverAppearsIsAbandoned(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 20 * time.Minute})
	d := repairFixture(now)
	wantOp(t, heartbeat(s, d, now), rpc.Operator_CREATE_REPLICA, 4, 5)
	if abandoned(s, d, now.Add(19*time.Minute)) {
		t.Fatal("abandoned inside AddTimeout")
	}
	if !abandoned(s, d, now.Add(21*time.Minute)) {
		t.Fatal("a placeholder never listed was not abandoned past AddTimeout")
	}
}

// An add whose copy is moving is never abandoned, however long it takes:
// the clock starts again whenever the learner's store reports copy
// progress, the learner is filled, or its match advances. It is abandoned
// AddTimeout after the last progress.
func TestASlowButProgressingAddIsNotAbandoned(t *testing.T) {
	start := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 10 * time.Minute})
	d := repairFixture(start)
	now := learnerAdded(t, s, d, start, time.Second)
	// 30 minutes of copying: bytes arrive every 5 minutes.
	for i := range 6 {
		now = now.Add(5 * time.Minute)
		s.ObserveCopy(1, 4, CopyMark{Index: 100, Term: 2, Furthest: uint64(i+1) << 30})
		if abandoned(s, d, now) {
			t.Fatalf("abandoned %v into a copy that is moving", now.Sub(start))
		}
	}
	// Filled; the log replay behind it advances its match, slowly.
	now = now.Add(9 * time.Minute)
	d.Stores[4].Placeholders, d.Stores[4].Filled = nil, []uint32{1}
	if abandoned(s, d, now) {
		t.Fatal("abandoned as the learner was filled")
	}
	for i := range 3 {
		now = now.Add(9 * time.Minute)
		s.ObserveProgress(1, 1_000_000, map[uint64]uint64{4: uint64(i+1) * 1000})
		if abandoned(s, d, now) {
			t.Fatalf("abandoned while the learner's match advances (step %d)", i)
		}
	}
	// It stops: the same report again is no progress.
	now = now.Add(9 * time.Minute)
	s.ObserveProgress(1, 1_000_000, map[uint64]uint64{4: 3000})
	if abandoned(s, d, now) {
		t.Fatal("abandoned 9 minutes after the last progress")
	}
	if !abandoned(s, d, now.Add(2*time.Minute)) {
		t.Fatal("not abandoned AddTimeout after the last progress")
	}
}

// A copy that keeps starting again from its first byte -- refused, cut
// off, redone -- moves bytes but makes no progress: only its furthest byte
// rising does. Such an add is abandoned AddTimeout after the furthest byte
// last rose.
func TestACopyLoopingFromZeroIsAbandoned(t *testing.T) {
	start := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 10 * time.Minute})
	d := repairFixture(start)
	now := learnerAdded(t, s, d, start, time.Second)
	first := CopyMark{Index: 100, Term: 2}
	// The copy gets to 3 GiB in 6 minutes: progress.
	for i := range 3 {
		now = now.Add(2 * time.Minute)
		first.Furthest = uint64(i+1) << 30
		s.ObserveCopy(1, 4, first)
		if abandoned(s, d, now) {
			t.Fatalf("abandoned while the copy's furthest byte rises")
		}
	}
	peak := now
	// Then it loops: the same copy from 0 to 2 GiB, again and again. Bytes
	// move; nothing gets further.
	for i := 0; now.Sub(peak) < 10*time.Minute-time.Minute; i++ {
		now = now.Add(30 * time.Second)
		c := first
		c.Furthest = uint64(i%2+1) << 30
		s.ObserveCopy(1, 4, c)
		if abandoned(s, d, now) {
			t.Fatalf("abandoned %v after the last rise, inside AddTimeout", now.Sub(peak))
		}
	}
	now = peak.Add(10*time.Minute + time.Second)
	s.ObserveCopy(1, 4, CopyMark{Index: 100, Term: 2, Furthest: 2 << 30})
	if !abandoned(s, d, now) {
		t.Fatal("a looping copy was not abandoned AddTimeout after its furthest byte last rose")
	}
}

// A copy that got far and failed is rebuilt at a newer index: the new copy
// starts the add's clock again when it first reports, and from then on is
// judged by how far it gets itself, not by where the failed one got. A
// slow, steady copy is not abandoned on its way past the old mark.
func TestANewerCopyAfterAFarFailedOneIsNotAbandoned(t *testing.T) {
	start := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 10 * time.Minute})
	d := repairFixture(start)
	now := learnerAdded(t, s, d, start, time.Second)
	for gib := uint64(1); gib <= 9; gib++ {
		now = now.Add(2 * time.Minute)
		s.ObserveCopy(1, 4, CopyMark{Index: 100, Term: 2, Furthest: gib << 30})
		if abandoned(s, d, now) {
			t.Fatalf("abandoned at %d GiB of a copy that is moving", gib)
		}
	}
	// It fails at 9 GiB of 10; the leader builds a newer one, which takes
	// as long to get as far.
	for gib := uint64(1); gib <= 10; gib++ {
		now = now.Add(2 * time.Minute)
		s.ObserveCopy(1, 4, CopyMark{Index: 300, Term: 2, Furthest: gib << 30})
		if abandoned(s, d, now) {
			t.Fatalf("abandoned at %d GiB of a newer copy that is moving", gib)
		}
	}
}

// Newer copies each reset the clock once, at most MaxCopyRestarts per add:
// a chain of rebuilds that each fail short of the furthest yet is
// abandoned, AddTimeout after the last reset it was allowed.
func TestAChainOfFailingNewerCopiesIsAbandoned(t *testing.T) {
	start := time.UnixMilli(1_800_000_000_000)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, AddTimeout: 10 * time.Minute})
	d := repairFixture(start)
	now := learnerAdded(t, s, d, start, time.Second)
	now = now.Add(time.Minute)
	s.ObserveCopy(1, 4, CopyMark{Index: 100, Term: 2, Furthest: 3 << 30})
	if abandoned(s, d, now) {
		t.Fatal("abandoned as the first copy moved")
	}
	var lastReset time.Time
	for k := uint64(1); k <= MaxCopyRestarts+1; k++ {
		for gib := uint64(1); gib <= 2; gib++ {
			now = now.Add(4 * time.Minute)
			s.ObserveCopy(1, 4, CopyMark{Index: 100 + 100*k, Term: 2, Furthest: gib << 30})
			if k <= MaxCopyRestarts {
				lastReset = now
			}
			if now.Sub(lastReset) < 10*time.Minute && abandoned(s, d, now) {
				t.Fatalf("newer copy %d: abandoned %v after the last reset", k, now.Sub(lastReset))
			}
		}
	}
	if !abandoned(s, d, lastReset.Add(10*time.Minute+time.Second)) {
		t.Fatalf("a chain of %d failing newer copies was not abandoned", MaxCopyRestarts+1)
	}
}

// Many partitions short of a voter, and one free store: no more adds wait
// on that store than MaxAddsPerStore, whatever the operator budget. The
// rest wait their turn, unstarted, and none is abandoned for it.
func TestThePerTargetAddCapHolds(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	parts := map[uint32][]uint64{}
	for pid := uint32(1); pid <= 10; pid++ {
		parts[pid] = []uint64{1, 2, 3}
	}
	d := balanceDir(now, []uint64{1, 2, 3, 4}, parts, nil)
	s := NewScheduler(SchedulerConfig{Replicas: 3, NoSplit: true, NoMerge: true, MaxOpsPerStore: 50,
		AddTimeout: time.Hour})
	c := &cluster{s: s, d: d, noFill: map[uint64]bool{4: true}}
	dead := now.Add(-DefaultTimeouts().Down - time.Minute)
	for range 60 {
		now = now.Add(5 * time.Second)
		for id, st := range d.Stores {
			st.LastHeartbeat = now
			if id == 2 {
				st.LastHeartbeat = dead
			}
		}
		for _, op := range s.Plan(d, now) {
			if op.GetKind() == rpc.Operator_REMOVE_LEARNER {
				t.Fatalf("%v: an add was abandoned waiting for the cap", op)
			}
			c.apply(op)
		}
		n := 0
		for _, a := range s.pending {
			if a.target == 4 {
				n++
			}
		}
		if n > 2 {
			t.Fatalf("%d adds wait on store 4, want at most MaxAddsPerStore (2): %+v", n, s.pending)
		}
	}
	if got := len(d.Stores[4].Placeholders); got != 2 {
		t.Errorf("store 4 holds %d placeholders, want the 2 the cap allows", got)
	}
}

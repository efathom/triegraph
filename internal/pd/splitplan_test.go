package pd

import (
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

const gib = 1 << 30

func dirSized(t *testing.T, now time.Time, sizes map[uint32]uint64, ranges map[uint32]kv.VIDRange) *Directory {
	t.Helper()
	d := NewDirectory()
	d.Stores[1] = &Store{
		ID: 1, Addr: "a", LastHeartbeat: now, Available: 500 * gib,
		PartitionBytes: sizes,
	}
	for pid, r := range ranges {
		d.Partitions[pid] = PartitionMeta{
			ID: pid, Voters: []uint64{1}, Leader: 1, ConfVer: 1, Range: r,
		}
	}
	return d
}

// Over the threshold, PD says split — and names both the new id and the cut
// point, because a store cannot invent either.
func TestSchedulerSplitsAnOversizedPartition(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	d := dirSized(t, now, map[uint32]uint64{1: 20 * gib}, map[uint32]kv.VIDRange{
		1: kv.FullRange(),
	})
	d.NextPID = 7

	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_SPLIT {
		t.Fatalf("ops = %v, want one SPLIT", kinds(ops))
	}
	if ops[0].GetNewPartitionId() != 7 {
		t.Errorf("new partition id = %d, want the allocator's 7", ops[0].GetNewPartitionId())
	}
	if ops[0].GetSplitAt() == 0 {
		t.Error("the SPLIT names no cut point; the store cannot invent one")
	}
}

func TestSchedulerLeavesARightSizedPartitionAlone(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	d := dirSized(t, now, map[uint32]uint64{1: 8 * gib}, map[uint32]kv.VIDRange{
		1: kv.FullRange(),
	})
	if ops := s.Plan(d, now); len(ops) != 0 {
		t.Errorf("a right-sized partition produced %v", kinds(ops))
	}
}

func TestSchedulerMergesTwoSmallAdjacentPartitions(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	d := dirSized(t, now,
		map[uint32]uint64{1: 1 * gib, 2: 1 * gib},
		map[uint32]kv.VIDRange{
			1: {Lo: 0, Hi: 100},
			2: {Lo: 100, Hi: ^uint64(0)},
		})
	ops := s.Plan(d, now)
	if len(ops) != 1 || ops[0].GetKind() != rpc.Operator_MERGE {
		t.Fatalf("ops = %v, want one MERGE", kinds(ops))
	}
	if ops[0].GetSource() == 0 {
		t.Error("the MERGE names no donor")
	}
}

// THE hysteresis test. Without it a partition at the boundary splits, the
// halves fall under the merge threshold, they merge, and the cluster does
// that forever.
func TestSchedulerDoesNotOscillate(t *testing.T) {
	now := time.Now()
	d := dirSized(t, now,
		map[uint32]uint64{1: 3 * gib, 2: 3 * gib},
		map[uint32]kv.VIDRange{
			1: {Lo: 0, Hi: 100},
			2: {Lo: 100, Hi: ^uint64(0)},
		})
	// Their union (6 GiB) exceeds this split threshold, so merging them
	// would immediately produce a partition that must be split again.
	tight := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 5 * gib, MergeSize: 4 * gib,
	})
	if ops := tight.Plan(d, now); len(ops) != 0 {
		t.Errorf("merged a pair whose union (6 GiB) exceeds the split size (5 GiB): %v", kinds(ops))
	}
	// With a sane threshold it does merge.
	sane := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	if ops := sane.Plan(d, now); len(ops) != 1 {
		t.Errorf("a mergeable pair produced %d operators", len(ops))
	}
}

// Non-adjacent partitions never merge, however small.
func TestSchedulerNeverMergesAcrossAGap(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 1, MaxOpsPerStore: 2, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	d := dirSized(t, now,
		map[uint32]uint64{1: 1 * gib, 2: 10 * gib, 3: 1 * gib},
		map[uint32]kv.VIDRange{
			1: {Lo: 0, Hi: 100},
			2: {Lo: 100, Hi: 200},
			3: {Lo: 200, Hi: ^uint64(0)},
		})
	for _, op := range s.Plan(d, now) {
		if op.GetKind() == rpc.Operator_MERGE && op.GetPartitionId() == 1 && op.GetSource() == 3 {
			t.Error("merged partitions 1 and 3 across partition 2's range")
		}
	}
}

// Correctness still outranks sizing.
func TestReplicaCorrectnessOutranksSplitting(t *testing.T) {
	now := time.Now()
	s := NewScheduler(SchedulerConfig{
		Replicas: 3, MaxOpsPerStore: 4, SplitSize: 16 * gib, MergeSize: 4 * gib,
	})
	d := dirSized(t, now, map[uint32]uint64{1: 100 * gib}, map[uint32]kv.VIDRange{
		1: kv.FullRange(),
	})
	d.NextPID = 9
	d.Stores[2] = &Store{ID: 2, Addr: "b", LastHeartbeat: now, Available: 500 * gib}
	d.Stores[3] = &Store{ID: 3, Addr: "c", LastHeartbeat: now, Available: 500 * gib}

	ops := s.Plan(d, now)
	if len(ops) == 0 || ops[0].GetKind() != rpc.Operator_CREATE_REPLICA {
		t.Errorf("first op = %v, want an add's CREATE_REPLICA before any split", kinds(ops))
	}
}

func TestSplitPointIsInsideTheRange(t *testing.T) {
	for _, r := range []kv.VIDRange{
		kv.FullRange(),
		{Lo: 100, Hi: 200},
		{Lo: 0, Hi: 2},
	} {
		at, ok := SplitPoint(PartitionMeta{Range: r})
		if !ok {
			continue
		}
		if at <= r.Lo || at >= r.Hi {
			t.Errorf("SplitPoint(%+v) = %d, outside the range", r, at)
		}
	}
	if _, ok := SplitPoint(PartitionMeta{Range: kv.VIDRange{Lo: 5, Hi: 6}}); ok {
		t.Error("a one-vertex range was reported splittable")
	}
}

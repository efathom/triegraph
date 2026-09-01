package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
	"triegraph/internal/server"
)

// noRouteResolver is a minimal server.OwnerResolver stub for these
// storage-layer tests: they exercise OpenFragment's read-barrier and
// range-ownership behavior, not owner resolution, so every lookup simply
// fails as "no route" — the same answer OwnerOf gave before the directory
// was wired in. The end-to-end test against a real PD directory is a later
// task, not this one.
type noRouteResolver struct{}

func (noRouteResolver) OwnerOf(vid uint64) (pie.PartitionID, error) {
	return 0, errors.New("noRouteResolver: no route configured in this test")
}

// The barrier must run before the snapshot is read. ts_read comes from PD
// FIRST, then OpenFragment calls ReadBarrier: because ts_read was taken
// before the barrier, everything committed at or below it was committed
// before the barrier was issued, so the barrier's guarantee covers it.
// Without that ordering a fragment can read a replica that has not applied
// commits its snapshot should contain — a silently short answer, the same
// failure class as a lost update.
//
// This also exercises ruling R14: Owns is a range test, not a materialised
// set. Two partitions are started so partition 1's range is genuinely
// narrower than the whole keyspace, and the vertex used to prove "not
// owned" is never written anywhere — it is simply a vid outside partition
// 1's range boundary, which is exactly what a range test should reject
// without touching storage.
func TestOpenFragmentBarriersBeforeReading(t *testing.T) {
	c := Start(t, 3, 2)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const etype = uint16(7)

	leader1 := c.Leader(1)
	if leader1 == nil {
		t.Fatal("partition 1 has no leader")
	}

	a, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex a: %v", err)
	}
	sib, err := leader1.NextVertexID(ctx, 1)
	if err != nil {
		t.Fatalf("allocate vertex sib: %v", err)
	}
	if err := leader1.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, a, []uint16{etype}); err != nil {
			return err
		}
		if err := x.CreateVertex(1, sib, []uint16{etype}); err != nil {
			return err
		}
		return x.SetEdgeLocal(1, a, etype, sib, 0, nil)
	}); err != nil {
		t.Fatalf("create vertices and edge: %v", err)
	}

	rng, err := leader1.Range(1)
	if err != nil {
		t.Fatalf("range of partition 1: %v", err)
	}
	if rng.Hi == ^uint64(0) {
		t.Fatal("partition 1's range was not narrowed by the two-partition split; test setup is wrong")
	}
	notOwned := rng.Hi // half-open range: Hi itself is the first excluded vid

	// ts_read is taken from PD BEFORE OpenFragment is called — see the
	// correctness argument in fragment.go's doc comment.
	ts, err := p.Client().Timestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}

	src := exec.NewKVCursorSource(leader1.Store(), 0, 1, []uint16{etype})
	defer src.Close()

	frag, err := server.OpenFragment(ctx, leader1, src, pie.PartitionID(1), ts, noRouteResolver{})
	if err != nil {
		t.Fatal(err)
	}

	if frag.Partition() != 1 {
		t.Errorf("Partition() = %d, want 1", frag.Partition())
	}
	if !frag.Owns(a) {
		t.Errorf("fragment does not own vertex %d, which partition 1 holds", a)
	}
	if frag.Owns(notOwned) {
		t.Errorf("fragment owns vertex %d, which is outside partition 1's range [%d,%d)",
			notOwned, rng.Lo, rng.Hi)
	}
	if owner, known := frag.OwnerOf(notOwned); known {
		t.Errorf("OwnerOf(%d) = (%d, true); noRouteResolver always fails, want (_, false)",
			notOwned, owner)
	}

	seen := map[uint64]bool{}
	frag.Vertices(func(v uint64) bool {
		seen[v] = true
		return true
	})
	if !seen[a] || !seen[sib] {
		t.Errorf("Vertices() = %v, want it to include %d and %d", seen, a, sib)
	}

	if d := frag.Graph().OutDegree(a); d != 1 {
		t.Errorf("OutDegree(%d) = %d, want 1", a, d)
	}
	var neighbors []uint64
	frag.Graph().OutNeighbors(a, func(w uint64) bool {
		neighbors = append(neighbors, w)
		return true
	})
	if len(neighbors) != 1 || neighbors[0] != sib {
		t.Errorf("OutNeighbors(%d) = %v, want [%d]", a, neighbors, sib)
	}
}

// R5 replaces the brief's "disable the barrier and confirm the test still
// passes" step, which verifies nothing (a quiescent cluster never shows the
// difference). Instead this asserts something the gate actually promises:
// a fragment opened without a read timestamp has no snapshot to speak of,
// and OpenFragment must refuse it outright rather than silently barrier
// against "no timestamp in particular".
func TestOpenFragmentRejectsZeroReadTimestamp(t *testing.T) {
	c := Start(t, 3, 1)
	leader := c.Leader(1)
	if leader == nil {
		t.Fatal("partition 1 has no leader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	src := exec.NewKVCursorSource(leader.Store(), 0, 1, []uint16{7})
	defer src.Close()

	_, err := server.OpenFragment(ctx, leader, src, pie.PartitionID(1), 0, noRouteResolver{})
	if err == nil {
		t.Fatal("OpenFragment(tsRead=0) succeeded, want a rejection")
	}
	t.Logf("rejected as expected: %v", err)
}

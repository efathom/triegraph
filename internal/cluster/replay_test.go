package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// A split's entry can replay after a crash at any point in applySplit, and
// must leave the same bytes as one uninterrupted application.
//
// The crash the nemesis actually found: killed after the applied index was
// recorded but before the moved rows were deleted from the old partition,
// the replica kept them for good and disagreed with its peers at the same
// index. Here every prefix of the step sequence is left as a crash would
// leave it, and the replay must finish the job.
func TestSplitReplaysToTheSameBytesFromAnyCrashPoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := &rpc.SplitCommand{NewPid: 2, SplitAt: 40, StoreTs: 0}

	// The reference: an uninterrupted split.
	ref := singleNode(t)
	seedVertices(t, ref, 1, 10, 20, 30, 40, 50, 60)
	if err := ref.Split(ctx, 1, 2, 40); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the reference's new partition", func() bool { return ref.LeaderID(2) != 0 })
	wantOld, wantNew := countVertices(t, ref, 1), countVertices(t, ref, 2)
	if wantOld != 3 || wantNew != 3 {
		t.Fatalf("reference split holds %d/%d vertices, want 3/3", wantOld, wantNew)
	}

	// Crash point A: rows copied and new range claimed, nothing else --
	// the state after step 1. Replaying must not re-copy (it would clobber
	// the new partition's later writes) and must narrow and delete.
	n := singleNode(t)
	seedVertices(t, n, 1, 10, 20, 30, 40, 50, 60)
	r, _ := n.Range(1)
	moved, err := n.data.ExtractRange(1, 40, r.Hi, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.data.ApplyVersionedOps(moved); err != nil {
		t.Fatal(err)
	}
	if err := n.data.ApplyOps([]kv.Op{rangeOp(2, kv.VIDRange{Lo: 40, Hi: r.Hi}, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := n.applySplit(1, 99, cmd); err != nil {
		t.Fatalf("replay from crash point A: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("after replay from A the old partition holds %d vertices, want %d", got, wantOld)
	}
	if got := countVertices(t, n, 2); got != wantNew {
		t.Errorf("after replay from A the new partition holds %d vertices, want %d", got, wantNew)
	}
	if got, _ := n.Range(1); got != (kv.VIDRange{Lo: r.Lo, Hi: 40}) {
		t.Errorf("after replay from A the old range is %+v", got)
	}

	// Crash point B: everything but the deletion -- the old code's
	// applied-index write was here, and the rows below stayed forever.
	n = singleNode(t)
	seedVertices(t, n, 1, 10, 20, 30, 40, 50, 60)
	r, _ = n.Range(1)
	moved, _ = n.data.ExtractRange(1, 40, r.Hi, 2)
	_ = n.data.ApplyVersionedOps(moved)
	_ = n.data.ApplyOps([]kv.Op{
		rangeOp(2, kv.VIDRange{Lo: 40, Hi: r.Hi}, 0),
		rangeOp(1, kv.VIDRange{Lo: r.Lo, Hi: 40}, 0),
	})
	if got := countVertices(t, n, 1); got != 6 {
		t.Fatalf("crash point B should leave all 6 vertices in the old partition, has %d", got)
	}
	if err := n.applySplit(1, 99, cmd); err != nil {
		t.Fatalf("replay from crash point B: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("after replay from B the old partition holds %d vertices, want %d -- "+
			"the moved rows were never deleted", got, wantOld)
	}

	// And a replay of a finished split changes nothing.
	if err := n.applySplit(1, 100, cmd); err != nil {
		t.Fatalf("replay of a finished split: %v", err)
	}
	if got := countVertices(t, n, 1); got != wantOld {
		t.Errorf("a second replay changed the old partition to %d vertices", got)
	}
	if got := countVertices(t, n, 2); got != wantNew {
		t.Errorf("a second replay changed the new partition to %d vertices", got)
	}
}

// A sealed partition is being copied by a merge; nothing may change it.
// Split of a sealed partition and merge INTO a sealed partition are both
// refused at proposal, and rejected at apply on every replica.
func TestASealedPartitionRefusesSplitAndMerge(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70) // 1 = [0,50), 2 = [50,inf)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := n.seal(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := n.Split(ctx, 2, 3, 100); !errors.Is(err, ErrSealed) {
		t.Fatalf("Split of a sealed partition = %v, want ErrSealed", err)
	}
	if err := n.Merge(ctx, 2, 1); !errors.Is(err, ErrSealed) {
		t.Fatalf("Merge into a sealed partition = %v, want ErrSealed", err)
	}
	// And at apply, for an entry that got in anyway: the verdict is a
	// rejection, the index advances, nothing moves.
	before := countVertices(t, n, 2)
	err := n.applySplit(2, 999, &rpc.SplitCommand{NewPid: 3, SplitAt: 100})
	if err == nil || !raftx.IsRejection(err) {
		t.Fatalf("applySplit on a sealed partition = %v, want a rejection", err)
	}
	if got := countVertices(t, n, 2); got != before {
		t.Errorf("the sealed partition changed: %d -> %d vertices", before, got)
	}
	if has, _ := n.hasRangeRecord(3); has {
		t.Error("the split claimed a new partition despite the seal")
	}
}

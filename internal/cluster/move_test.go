package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// A SPLIT operator must actually split, not be refused as it was in M2-3.
func TestSplitOperatorIsExecuted(t *testing.T) {
	n := singleNode(t)
	seedVertices(t, n, 1, 10, 60)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// An operator is refused until the partition has a range record:
	// PD computed the cut against the range it holds, and a store with
	// no record would cut "everything".
	cv, err := n.confVer(1)
	if err != nil {
		t.Fatal(err)
	}
	err = n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_SPLIT, PartitionId: 1, NewPartitionId: 2, SplitAt: 50, ConfVer: cv,
	})
	if !errors.Is(err, ErrNoRange) {
		t.Fatalf("SPLIT on a partition with no range record = %v, want ErrNoRange", err)
	}
	if err := n.SetRange(ctx, 1, kv.FullRange()); err != nil {
		t.Fatal(err)
	}
	cv, err = n.confVer(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_SPLIT, PartitionId: 1,
		NewPartitionId: 2, SplitAt: 50, ConfVer: cv,
	}); err != nil {
		t.Fatalf("the SPLIT operator was refused: %v", err)
	}
	waitFor(t, "the new partition", func() bool {
		r, err := n.Range(2)
		return err == nil && r.Lo == 50
	})
	if got, _ := n.Range(1); got != (kv.VIDRange{Lo: 0, Hi: 50}) {
		t.Errorf("old range = %+v, want [0,50)", got)
	}
}

// A MERGE operator names its donor in `source`.
func TestMergeOperatorIsExecuted(t *testing.T) {
	n := splitThen(t, 10, 60)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cv, err := n.confVer(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_MERGE, PartitionId: 1, Source: 2, ConfVer: cv,
	}); err != nil {
		t.Fatalf("the MERGE operator was refused: %v", err)
	}
	if got, _ := n.Range(1); got != kv.FullRange() {
		t.Errorf("merged range = %+v, want the whole keyspace", got)
	}
}

// A split operator that names no cut point is a bug in PD, not a no-op.
func TestSplitOperatorRequiresACutPoint(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cv, _ := n.confVer(1)
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_SPLIT, PartitionId: 1, NewPartitionId: 2, ConfVer: cv,
	}); err == nil {
		t.Error("a SPLIT with no cut point was accepted")
	}
}

// A move that is not a move is a caller bug.
func TestMoveReplicaValidatesItsArguments(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, c := range []struct{ src, dst uint64 }{{0, 2}, {1, 0}, {2, 2}} {
		if err := n.moveReplica(ctx, 1, c.src, c.dst); err == nil {
			t.Errorf("move from %d to %d was accepted", c.src, c.dst)
		}
	}
}

// A move only vacates its source: the target is added by PD's add
// sequence, learner first, and must already be a voter. A move that would
// add it would add an empty voter.
func TestMoveReplicaRequiresAVoterTarget(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := n.moveReplica(ctx, 1, 1, 2)
	if err == nil || err.Error() != "cluster: move partition 1: target 2 is not a voter yet" {
		t.Fatalf("move onto a non-voter = %v, want it refused", err)
	}
	if voters, _ := n.Voters(1); len(voters) != 1 {
		t.Fatalf("voters after the refused move = %v, want the one it had", voters)
	}
}

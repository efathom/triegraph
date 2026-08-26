package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// An operator computed against a superseded membership must be refused.
func TestApplyOperatorRejectsAStaleEpoch(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	voters, err := n.Voters(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(voters) != 1 {
		t.Fatalf("voters = %v, want one", voters)
	}
	err = n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_REPLICA, PartitionId: 1, Target: 2, ConfVer: 9999,
	})
	if !errors.Is(err, ErrStaleOperator) {
		t.Errorf("ApplyOperator with a mismatched epoch = %v, want ErrStaleOperator", err)
	}
}

func TestApplyOperatorRejectsAnUnhostedPartition(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_REPLICA, PartitionId: 99, Target: 2,
	}); err == nil {
		t.Error("an operator for an unhosted partition was accepted")
	}
}

// NOOP is a legal operator: PD sends it when it has nothing for a store.
func TestApplyOperatorNoop(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.ApplyOperator(ctx, &rpc.Operator{Kind: rpc.Operator_NOOP, PartitionId: 1}); err != nil {
		t.Errorf("NOOP returned %v", err)
	}
}

// SPLIT and MERGE must fail loudly rather than be silently dropped.
func TestApplyOperatorRefusesUnimplementedKinds(t *testing.T) {
	n := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cv, err := n.confVer(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []rpc.Operator_Kind{rpc.Operator_SPLIT, rpc.Operator_MERGE} {
		if err := n.ApplyOperator(ctx, &rpc.Operator{
			Kind: k, PartitionId: 1, Target: 2, ConfVer: cv,
		}); err == nil {
			t.Errorf("%v was accepted; it is not implemented until M2-6", k)
		}
	}
}

func TestHeartbeatReportsHostedPartitions(t *testing.T) {
	n := singleNode(t)
	req := n.heartbeatRequest()
	if req.GetStore().GetId() != 1 {
		t.Errorf("store id = %d, want 1", req.GetStore().GetId())
	}
	if len(req.GetPartitions()) != 1 || req.GetPartitions()[0].GetId() != 1 {
		t.Errorf("partitions = %v, want just partition 1", req.GetPartitions())
	}
	if req.GetStore().GetAddr() == "" {
		t.Error("the heartbeat does not carry this store's address")
	}
}

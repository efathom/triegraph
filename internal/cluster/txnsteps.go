package cluster

import (
	"context"
	"errors"
	"fmt"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// txnStepsServer serves rpc.TxnSteps on a node.
//
// A transaction step has to be proposed through the group that owns the
// key's partition, and a coordinator on a node that runs no such group has
// nothing to propose on and no raft message to forward. It sends the step
// here instead; this node's group does the replication, and this node's
// apply produces the reply. See TxnRouter.writeTxn and the generated
// service doc.
type txnStepsServer struct {
	rpc.UnimplementedTxnStepsServer
	n *Node
}

// Step applies one replicated command through this node's group.
func (s *txnStepsServer) Step(ctx context.Context, req *rpc.TxnStepRequest) (*rpc.TxnStepResponse, error) {
	c := req.GetCmd()
	if !s.n.Hosts(c.GetPid()) {
		return notHostedStep(c.GetPid()), nil
	}
	return stepResponse(s.n.WriteTxn(ctx, c.GetPid(), c)), nil
}

// CheckPrimary applies a CHECK_PRIMARY and reads the decision back from
// this node's own state, in one call. Two calls could put the read on a
// lagging replica and answer pending for a decision already made.
func (s *txnStepsServer) CheckPrimary(ctx context.Context, req *rpc.TxnCheckPrimaryRequest) (*rpc.TxnCheckPrimaryResponse, error) {
	pid := req.GetPid()
	if !s.n.Hosts(pid) {
		return &rpc.TxnCheckPrimaryResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_NOT_HOSTED,
			Error:  fmt.Sprintf("partition %d is not hosted on this node", pid),
		}, nil
	}
	cmd := txn.CheckPrimaryCommand(pid, req.GetPrimary(), req.GetStartTs(), req.GetNowMs())
	if err := s.n.WriteTxn(ctx, pid, cmd); err != nil {
		r := stepResponse(err)
		return &rpc.TxnCheckPrimaryResponse{Result: r.Result, Error: r.Error}, nil
	}
	var (
		st       txn.Status
		commitTS uint64
		serr     error
	)
	if err := s.n.Read(pid, func(x *kv.Txn) error {
		st, commitTS, serr = txn.PrimaryStatus(x, pid, req.GetPrimary(), req.GetStartTs())
		return nil
	}); err != nil {
		return &rpc.TxnCheckPrimaryResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_ERROR, Error: err.Error()}, nil
	}
	if serr != nil {
		return &rpc.TxnCheckPrimaryResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_ERROR, Error: serr.Error()}, nil
	}
	return &rpc.TxnCheckPrimaryResponse{
		Result:   rpc.TxnStepResult_TXN_STEP_RESULT_OK,
		Status:   statusToWire(st),
		CommitTs: commitTS,
	}, nil
}

// Read serves one transactional key at a snapshot from this node's copy,
// barrier first and ownership checked, exactly as a local read would.
func (s *txnStepsServer) Read(ctx context.Context, req *rpc.TxnReadRequest) (*rpc.TxnReadResponse, error) {
	pid := req.GetPid()
	if !s.n.Hosts(pid) {
		return &rpc.TxnReadResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_NOT_HOSTED,
			Error:  fmt.Sprintf("partition %d is not hosted on this node", pid),
		}, nil
	}
	r := &TxnRouter{Node: s.n}
	val, found, err := r.readLocal(ctx, pid, req.GetKey(), req.GetReadTs())
	if err != nil {
		step := stepResponse(err)
		return &rpc.TxnReadResponse{
			Result: step.Result, Lock: step.Lock, LockedKey: step.LockedKey, Error: step.Error,
		}, nil
	}
	return &rpc.TxnReadResponse{
		Result: rpc.TxnStepResult_TXN_STEP_RESULT_OK, Value: val, Found: found,
	}, nil
}

func notHostedStep(pid uint32) *rpc.TxnStepResponse {
	return &rpc.TxnStepResponse{
		Result: rpc.TxnStepResult_TXN_STEP_RESULT_NOT_HOSTED,
		Error:  fmt.Sprintf("partition %d is not hosted on this node", pid),
	}
}

// stepResponse classifies a step's error for the wire. The classes are the
// ones the coordinator acts on differently: a conflict aborts, a lock is
// resolved and retried, a move is re-routed, a host refusal tries another
// holder. Collapsing them into one "failed" would erase the reaction.
func stepResponse(err error) *rpc.TxnStepResponse {
	switch {
	case err == nil:
		return &rpc.TxnStepResponse{Result: rpc.TxnStepResult_TXN_STEP_RESULT_OK}
	case errors.Is(err, txn.ErrWriteConflict):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_CONFLICT, Error: err.Error()}
	case errors.Is(err, txn.ErrAlreadyRolledBack), errors.Is(err, txn.ErrAlreadyCommitted):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_ALREADY_ROLLED_BACK, Error: err.Error()}
	case errors.Is(err, ErrNotHosted):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_NOT_HOSTED, Error: err.Error()}
	case errors.Is(err, txn.ErrMoved), pd.IsStaleRoute(err):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_MOVED, Error: err.Error()}
	case errors.Is(err, txn.ErrNoLock):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_NO_LOCK, Error: err.Error()}
	case errors.Is(err, txn.ErrTxnTooLarge):
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_TOO_LARGE, Error: err.Error()}
	}
	if l, key, ok := txn.IsLocked(err); ok {
		return &rpc.TxnStepResponse{
			Result: rpc.TxnStepResult_TXN_STEP_RESULT_LOCKED, Lock: l.Encode(), LockedKey: key,
		}
	}
	return &rpc.TxnStepResponse{
		Result: rpc.TxnStepResult_TXN_STEP_RESULT_ERROR, Error: err.Error()}
}

// statusToWire mirrors txn.Status onto the wire enum. Anything unknown is
// PENDING, which the resolver refuses to act on — the safe direction.
func statusToWire(s txn.Status) rpc.TxnStatus {
	switch s {
	case txn.StatusCommitted:
		return rpc.TxnStatus_TXN_STATUS_COMMITTED
	case txn.StatusRolledBack:
		return rpc.TxnStatus_TXN_STATUS_ROLLED_BACK
	}
	return rpc.TxnStatus_TXN_STATUS_PENDING
}

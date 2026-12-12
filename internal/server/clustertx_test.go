package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.etcd.io/raft/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/txn"
)

// A commit's outcome reaches the client as what it can act on: a conflict
// (retry), an unknown outcome (check), a transaction too large (split).
func TestACommitsOutcomeMapsToWhatTheClientCanDo(t *testing.T) {
	inDoubt := fmt.Errorf("%w: transaction 7: %w (last: %w)", txn.ErrCommitInDoubt,
		context.DeadlineExceeded, errors.New("unreachable"))
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"prewrite conflict", fmt.Errorf("%w: partition 1: %w", txn.ErrConflict, txn.ErrWriteConflict), exec.ErrConflict},
		{"rolled back by a resolver", fmt.Errorf("txn: rolled back: %w", txn.ErrNoLock), exec.ErrConflict},
		{"rolled back before a prewrite", fmt.Errorf("p: %w", txn.ErrAlreadyRolledBack), exec.ErrConflict},
		{"stale route", fmt.Errorf("%w: moved", txn.ErrMoved), exec.ErrConflict},
		{"in doubt", inDoubt, exec.ErrCommitUnknown},
		{"too large", fmt.Errorf("%w: partition 1", txn.ErrTxnTooLarge), exec.ErrTxnTooLarge},
	}
	for _, c := range cases {
		got := commitError(c.err)
		if !errors.Is(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
		if !errors.Is(got, c.err) {
			t.Errorf("%s: the cause is lost: %v", c.name, got)
		}
	}
	// An in-doubt commit is never reported as a conflict to retry: it may
	// have committed, and a blind retry would apply it twice.
	if got := commitError(inDoubt); errors.Is(got, exec.ErrConflict) {
		t.Errorf("in doubt maps to a conflict: %v", got)
	}
	if commitError(nil) != nil {
		t.Error("a clean commit maps to an error")
	}
}

// A remote read refused as too old for the serving node's store is a
// retryable transient error that names it, never data.
func TestARemoteReadPastTheDiscardIsTransient(t *testing.T) {
	err := remoteReadError(2, 3, status.Error(codes.Aborted, "rpc: partition 2: snapshot too old: kv: read at ts 5"))
	if !errors.Is(err, exec.ErrTransient) || !strings.Contains(err.Error(), "snapshot too old") {
		t.Errorf("remoteReadError = %v, want exec.ErrTransient naming the snapshot too old", err)
	}
	if err := remoteReadError(2, 3, status.Error(codes.Unavailable, "refused")); !errors.Is(err, exec.ErrTransient) {
		t.Errorf("an unreachable node = %v, want exec.ErrTransient", err)
	}
	if err := beginError(context.Background(), errors.New("no PD leader")); !errors.Is(err, exec.ErrTransient) {
		t.Errorf("a timestamp refused at BEGIN = %v, want exec.ErrTransient", err)
	}
	if err := remoteReadError(2, 3, status.Error(codes.Internal, "boom")); errors.Is(err, exec.ErrTransient) {
		t.Errorf("an internal failure maps to transient: %v", err)
	}
	if !errors.Is(commitError(fmt.Errorf("%w: partition 1: reset", txn.ErrAborted)), exec.ErrTransient) {
		t.Error("an aborted commit is not transient")
	}
}

// A vertex id the transaction could not allocate because its partition had
// no leader to take the proposal (an election under way) is transient: the
// statement is retryable as it stands. The M5-1 driver gate found the first
// CREATE after a cluster started reported as a DatabaseError, which no
// driver retries.
func TestADroppedIDAllocationIsTransient(t *testing.T) {
	err := allocError(fmt.Errorf("cluster: write: %w", raft.ErrProposalDropped), true)
	if !errors.Is(err, exec.ErrTransient) {
		t.Errorf("a dropped allocation = %v, want exec.ErrTransient", err)
	}
	if err := allocError(fmt.Errorf("w: %w: partition 2", cluster.ErrNoRange), true); !errors.Is(err, exec.ErrTransient) {
		t.Errorf("an allocation before the range is adopted = %v, want exec.ErrTransient", err)
	}
	other := errors.New("kv: range exhausted")
	if err := allocError(other, true); errors.Is(err, exec.ErrTransient) {
		t.Errorf("any other allocation failure = %v, want it unchanged", err)
	}
}

// Without a PD link nothing will ever adopt a range, so a partition with
// none is a configuration error, said plainly -- not a transient one the
// driver retries until its retry time runs out.
func TestAnAllocationWithNoRangeAndNoPDIsNotTransient(t *testing.T) {
	err := allocError(fmt.Errorf("w: %w: partition 2", cluster.ErrNoRange), false)
	if errors.Is(err, exec.ErrTransient) {
		t.Fatalf("no range and no PD = %v, want a plain error", err)
	}
	if !errors.Is(err, cluster.ErrNoRange) || !strings.Contains(err.Error(), "range") {
		t.Errorf("no range and no PD = %v, want it to say the ranges must be set", err)
	}
}

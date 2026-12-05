package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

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

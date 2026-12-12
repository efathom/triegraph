package cluster

import (
	"errors"
	"fmt"
	"testing"

	"triegraph/internal/txn"
)

// A verdict is a verdict on the far side of the wire too: a coordinator
// retries what is not one for ever.
func TestAVerdictCrossesTheWire(t *testing.T) {
	for _, want := range []error{
		txn.ErrWriteConflict, txn.ErrAlreadyRolledBack, txn.ErrMoved,
		txn.ErrNoLock, txn.ErrTxnTooLarge, txn.ErrMalformedCommand,
	} {
		got := stepError(stepResponse(fmt.Errorf("partition 2: %w", want)))
		if !errors.Is(got, want) {
			t.Errorf("%v arrives as %v", want, got)
		}
		if txn.IsRejection(got) != txn.IsRejection(want) {
			t.Errorf("%v: IsRejection is %v after the wire", want, txn.IsRejection(got))
		}
	}
}

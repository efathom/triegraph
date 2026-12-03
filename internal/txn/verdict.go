package txn

import "errors"

// ErrMalformedCommand means a replicated step is structurally wrong: the
// wrong partition, an operation this build does not recognise, a resolve
// naming more than one key.
//
// It is a VERDICT, not a fault. The command's bytes are the same on every
// replica, so every replica rejects it identically and the state machines
// stay in step. Distinct from ErrCorruptRecord, which is about bytes read
// back from the local STORE and therefore says nothing about what another
// replica would see.
var ErrMalformedCommand = errors.New("txn: malformed command")

// IsRejection reports whether an error from ApplyCommand is a deterministic
// verdict rather than a local failure.
//
// This is the distinction the apply path could not previously make, and the
// one it needs most. cluster.applyTxn reports Apply's error to the proposer
// and advances the applied index without writing — which is exactly right
// for a write conflict, because every replica reaches that conclusion from
// the same bytes and the same state, and exactly wrong for a Badger read
// error, because only this replica saw it. In that second case one replica
// silently keeps the pre-command state while the others move on, and nothing
// reports the divergence: the applied indexes agree, so no catch-up is
// triggered and only a byte-for-byte replica comparison would ever notice.
//
// The list is an ALLOWLIST, and it has to be. An unrecognised error is
// treated as a fault, which stops the group — noisy, and safe. The reverse
// default would make every future error that nobody classified into a silent
// divergence.
//
// ErrCorruptRecord is deliberately absent. A record that will not decode is
// either a bug in this build, in which case every replica hits it and the
// group should stop anyway, or local corruption, in which case it is the
// definition of a state one replica does not share.
func IsRejection(err error) bool {
	if err == nil {
		return false
	}
	// ErrLockedAt unwraps to ErrKeyLocked, so it is covered here too.
	for _, sentinel := range []error{
		ErrWriteConflict,
		ErrKeyLocked,
		ErrAlreadyRolledBack,
		ErrAlreadyCommitted,
		ErrStillPending,
		ErrNoLock,
		ErrTxnTooLarge,
		ErrMalformedCommand,
	} {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

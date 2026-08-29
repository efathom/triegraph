package raftx

import "errors"

// Rejection marks an apply error that every replica reaches identically.
//
// The apply loop has to answer one question about every error a state
// machine returns: did the OTHER replicas return it too? A write conflict
// did — it is computed from the entry's bytes and from state the log already
// agreed about, so all three replicas reject it, all three stay in step, and
// handing the error back to the proposer is simply reporting a decision the
// cluster made. A Badger read error did not. Only this replica saw it, and
// treating it the same way means this replica silently keeps the pre-command
// state while the others move on — with the applied indexes still agreeing,
// so nothing triggers a catch-up and only a byte-for-byte replica comparison
// would ever notice.
//
// That distinction cannot be made here: raftx does not know what a write
// conflict is. So the state machine makes it, by wrapping the errors it
// knows to be deterministic. Everything else is a fault and stops the group,
// which is what the rest of this package's safety argument already assumes —
// a node that cannot apply must also stop talking.
//
// The wrapper is transparent: Error() and Unwrap() both defer to the inner
// error, so a caller testing errors.Is or matching on the message sees
// exactly what the state machine returned.
type Rejection struct{ Err error }

func (r *Rejection) Error() string { return r.Err.Error() }
func (r *Rejection) Unwrap() error { return r.Err }

// Reject marks err as a deterministic verdict. Reject(nil) is nil, so a
// caller can wrap unconditionally.
func Reject(err error) error {
	if err == nil {
		return nil
	}
	return &Rejection{Err: err}
}

// IsRejection reports whether err was marked as a deterministic verdict.
func IsRejection(err error) bool {
	var r *Rejection
	return errors.As(err, &r)
}

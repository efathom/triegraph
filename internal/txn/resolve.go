package txn

import (
	"errors"
	"fmt"
	"log"
	"os"

	"triegraph/internal/kv"
)

// driftDebug gates the [DEBUG-drift] traces used to reconstruct a torn
// transaction from a chaos run. They are off unless TRIEGRAPH_DEBUG_DRIFT
// is set, because they print on every read and decision. See
// internal_docs/2026-09-13-conservation-drift-investigation.md.
var driftDebug = os.Getenv("TRIEGRAPH_DEBUG_DRIFT") != ""

func driftLog(format string, args ...any) {
	if driftDebug {
		log.Printf(format, args...)
	}
}

// ErrStillPending means the transaction has not decided yet. The caller
// retries rather than guessing.
var ErrStillPending = errors.New("txn: transaction is still pending")

// Status is a transaction's decision, as read from its primary.
type Status int

const (
	StatusPending Status = iota
	StatusCommitted
	StatusRolledBack
)

func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusCommitted:
		return "committed"
	case StatusRolledBack:
		return "rolled back"
	}
	return "unknown"
}

// CheckPrimary determines a transaction's fate from its primary key, rolling
// the primary back if its coordinator has been gone longer than the TTL.
//
// THE rule: a transaction is committed if and only if its primary has a
// commit record. Everything else follows.
//
// This must run inside a WRITE closure, because the expired-TTL case writes
// a rollback record. That write is what makes the decision final.
func CheckPrimary(x *kv.Txn, pid uint32, primary []byte, startTS, nowMillis uint64) (Status, uint64, error) {
	l, locked, err := ReadLock(x, pid, primary)
	if err != nil {
		return StatusPending, 0, err
	}
	if locked && l.StartTS == startTS {
		if !l.Expired(nowMillis) {
			// The coordinator may simply be slow. Killing it here would
			// abort transactions for being unlucky.
			return StatusPending, 0, nil
		}
		// The coordinator is presumed gone. Roll the PRIMARY back now, and
		// note the order: this write is what makes the decision final. Once
		// the primary has a rollback record, no coordinator can commit the
		// transaction, because CommitKeys refuses a key whose lock is gone.
		// Touching a secondary first would leave a window in which the
		// coordinator wakes, commits the primary, and the transaction is
		// torn.
		if err := RollbackKeys(x, pid, [][]byte{primary}, startTS); err != nil {
			return StatusPending, 0, err
		}
		driftLog("[DEBUG-drift] CheckPrimary ROLLBACK pid=%d key=%x start_ts=%d now=%d",
			pid, primary, startTS, nowMillis)
		return StatusRolledBack, 0, nil
	}
	return recordedDecision(x, pid, primary, startTS)
}

// PrimaryStatus reads a transaction's fate WITHOUT deciding it.
//
// CheckPrimary can write, so it has to be replicated; this cannot, so it can
// be answered from the local state machine. That is how a resolver learns
// what its own CHECK_PRIMARY command decided: the command has applied
// locally by the time the propose returns, and a decision, once made, never
// changes — a later read can only turn pending into decided.
func PrimaryStatus(x *kv.Txn, pid uint32, primary []byte, startTS uint64) (Status, uint64, error) {
	l, locked, err := ReadLock(x, pid, primary)
	if err != nil {
		return StatusPending, 0, err
	}
	if locked && l.StartTS == startTS {
		// Still held, and only CheckPrimary may judge the TTL.
		return StatusPending, 0, nil
	}
	return recordedDecision(x, pid, primary, startTS)
}

// recordedDecision reads the decision already recorded for one transaction on
// one key, for a key that carries no lock of ours.
//
// Not primary-specific: the write record is where a transaction's fate lives
// for EVERY key it touched, and commit and rollback both consult it before
// acting on a key whose lock is gone.
func recordedDecision(x *kv.Txn, pid uint32, key []byte, startTS uint64) (Status, uint64, error) {
	rec, commitTS, found, err := LatestWrite(x, pid, key, ^uint64(0))
	if err != nil {
		return StatusPending, 0, err
	}
	for found && rec.StartTS != startTS {
		// A newer transaction's record. Walk back to ours — but only as far
		// as our own start timestamp.
		//
		// Nothing of ours can be recorded below it: a commit record sits at
		// a commit timestamp, which checkCommitTS guarantees is above the
		// start, and a rollback record sits at exactly the start. So a
		// record older than startTS proves ours is not here, and every scan
		// past that point is wasted work.
		//
		// The bound is what keeps this off the critical path. CommitKeys and
		// RollbackKeys call this whenever a key carries no lock, and they run
		// on the partition's single apply goroutine — so on a hot key with a
		// long version history (there is no MVCC GC yet, so histories only
		// grow) an unbounded walk blocked every other command on the
		// partition behind one resolver's roll-forward.
		if commitTS <= startTS {
			found = false
			break
		}
		rec, commitTS, found, err = LatestWrite(x, pid, key, commitTS-1)
		if err != nil {
			return StatusPending, 0, err
		}
	}
	switch {
	case !found:
		// No lock and no record. The transaction never prewrote here, or a
		// resolver already cleaned it. Treat as aborted: a transaction with
		// no evidence anywhere cannot have committed.
		return StatusRolledBack, 0, nil
	case rec.Committed():
		return StatusCommitted, commitTS, nil
	default:
		return StatusRolledBack, 0, nil
	}
}

// ResolveOnPartition applies a decided transaction's fate to one of its keys.
func ResolveOnPartition(x *kv.Txn, pid uint32, key []byte, startTS uint64, status Status, commitTS uint64) error {
	switch status {
	case StatusCommitted:
		if commitTS == 0 {
			return fmt.Errorf("%w: rolling %x forward with no commit timestamp",
				ErrMalformedCommand, key)
		}
		// The SAME commit timestamp as the primary. A different one would
		// place the two halves of one transaction at different points in
		// the global order, which is a torn transaction with extra steps.
		driftLog("[DEBUG-drift] ResolveOnPartition COMMIT pid=%d key=%x start_ts=%d commit_ts=%d",
			pid, key, startTS, commitTS)
		return CommitKeys(x, pid, [][]byte{key}, startTS, commitTS)
	case StatusRolledBack:
		driftLog("[DEBUG-drift] ResolveOnPartition ROLLBACK pid=%d key=%x start_ts=%d",
			pid, key, startTS)
		return RollbackKeys(x, pid, [][]byte{key}, startTS)
	default:
		return fmt.Errorf("%w: %x held by transaction %d", ErrStillPending, key, startTS)
	}
}

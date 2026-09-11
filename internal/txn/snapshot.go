package txn

import (
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

// ErrLockedAt reports a key that is in doubt at the read timestamp.
//
// It carries the lock and the key rather than just saying "locked", because
// the caller's next move is to resolve it — and resolving needs the primary
// pointer and the start timestamp the lock holds.
type ErrLockedAt struct {
	Lock Lock
	Key  []byte
}

func (e *ErrLockedAt) Error() string {
	return fmt.Sprintf("txn: key %x is locked by transaction %d (primary %x)",
		e.Key, e.Lock.StartTS, e.Lock.Primary)
}

// Unwrap makes ErrLockedAt match ErrKeyLocked, so a caller can test the
// sentinel and still recover the lock it needs to resolve.
func (e *ErrLockedAt) Unwrap() error { return ErrKeyLocked }

// IsLocked extracts the lock from an in-doubt error.
func IsLocked(err error) (Lock, []byte, bool) {
	var e *ErrLockedAt
	if errors.As(err, &e) {
		return e.Lock, e.Key, true
	}
	return Lock{}, nil, false
}

// Get reads a key as of readTS.
//
// Three steps: check for a lock that could affect this snapshot, find the
// newest commit record at or below readTS, then read the version it names.
func Get(x *kv.Txn, pid uint32, key []byte, readTS uint64) ([]byte, bool, error) {
	// Refused, not answered. Below the safe point the versions this read
	// needs may be gone, and whatever survived would look like data.
	if safe, err := SafePoint(x, pid); err != nil {
		return nil, false, err
	} else if readTS < safe {
		return nil, false, fmt.Errorf("read at %d, safe point %d: %w", readTS, safe, ErrSnapshotTooOld)
	}

	// A lock ABOVE readTS belongs to a transaction that started after our
	// snapshot and cannot affect it, however far along it is. Blocking on
	// every lock would let one long transaction stall every reader.
	l, locked, err := ReadLock(x, pid, key)
	if err != nil {
		return nil, false, err
	}
	if locked && l.StartTS <= readTS {
		return nil, false, &ErrLockedAt{Lock: l, Key: append([]byte(nil), key...)}
	}

	// Walk commit records newest-first. A rollback is a HOLE, not an
	// answer: an aborted write never existed, so the read continues past it.
	var (
		rec   WriteRecord
		found bool
	)
	prefix := kv.WritePrefix(pid, key)
	err = x.ScanFrom(prefix, kv.WriteSeek(pid, key, readTS), func(k, v []byte) error {
		if _, _, ok := kv.ParseVersionedKey(k); !ok {
			return nil
		}
		r, derr := DecodeWriteRecord(v)
		if derr != nil {
			return derr
		}
		if r.Kind == KindRollback {
			return nil // keep walking
		}
		rec, found = r, true
		return kv.ErrStopScan
	})
	if err != nil && !errors.Is(err, kv.ErrStopScan) {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	if rec.Kind == KindDelete {
		return nil, false, nil // a committed tombstone: gone, not stale
	}

	val, err := x.Get(kv.DataKey(pid, key, rec.StartTS))
	if errors.Is(err, kv.ErrNotFound) {
		// The commit record is the PROMISE that this version exists. Its
		// absence is corruption, not a miss, and reporting a miss would
		// silently turn lost data into an empty result.
		return nil, false, fmt.Errorf(
			"txn: key %x has a commit record for start_ts %d but no version",
			key, rec.StartTS)
	}
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

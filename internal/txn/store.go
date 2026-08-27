package txn

import (
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

var (
	// ErrWriteConflict means someone committed to this key after our
	// snapshot. Retrying needs a NEW start timestamp; retrying with the
	// same one hits the same conflict forever.
	ErrWriteConflict = errors.New("txn: write conflict")
	// ErrKeyLocked means another transaction holds the key. The caller may
	// resolve the lock and retry.
	ErrKeyLocked = errors.New("txn: key is locked by another transaction")
)

// Mutation is one key's intended change.
type Mutation struct {
	Key   []byte
	Value []byte
	Kind  Kind
}

// Prewrite stages locks and versions for a transaction on one partition.
//
// It is a CLOSURE run by cluster.Node.Write, which means the conflict check
// below executes once, on the leader, and only its effects replicate. That
// matters: the check is a read-then-write, and if every replica evaluated it
// against its own local state, two replicas could reach different answers
// and diverge. Plan 1 built Simulate for exactly this.
func Prewrite(x *kv.Txn, pid uint32, muts []Mutation, primary []byte, startTS, ttlMillis uint64) error {
	for _, m := range muts {
		// Conflict 1: someone else holds the key.
		l, ok, err := ReadLock(x, pid, m.Key)
		if err != nil {
			return err
		}
		if ok {
			if l.StartTS != startTS {
				// Typed, so the coordinator can RESOLVE the blocker rather
				// than just aborting. A prewrite that only aborts
				// deadlocks against the previous transaction's
				// asynchronous secondary commit: that commit and this
				// prewrite each hold what the other needs.
				return &ErrLockedAt{Lock: l, Key: append([]byte(nil), m.Key...)}
			}
			// Our own lock. A coordinator retrying after a timeout must not
			// abort itself.
			continue
		}
		// Conflict 2: someone committed under us since our snapshot. This
		// is the write-write check that makes the isolation level snapshot
		// isolation rather than read-committed.
		if _, commitTS, found, err := LatestWrite(x, pid, m.Key, ^uint64(0)); err != nil {
			return err
		} else if found && commitTS > startTS {
			return fmt.Errorf("%w: %x was committed at %d, after our start %d",
				ErrWriteConflict, m.Key, commitTS, startTS)
		}

		if err := x.Set(kv.LockKey(pid, m.Key), Lock{
			Primary: primary, StartTS: startTS, Kind: m.Kind, TTLMillis: ttlMillis,
		}.Encode()); err != nil {
			return err
		}
		// The value is staged now and becomes visible only when the commit
		// record appears. A delete stages nothing; its Kind in the commit
		// record is what makes it a delete.
		if m.Kind != KindDelete {
			if err := x.Set(kv.DataKey(pid, m.Key, startTS), m.Value); err != nil {
				return err
			}
		}
	}
	return nil
}

// CommitKeys turns this transaction's locks into commit records.
//
// The record appears and the lock disappears in the SAME batch. Split across
// two, a crash between them leaves a committed key that still looks locked —
// forever, because the resolver would find a commit record and a lock and
// have no rule for that.
func CommitKeys(x *kv.Txn, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return err
		}
		if !ok {
			// Already committed by a resolver rolling us forward, or
			// already rolled back. Either way the decision is made and
			// re-asserting it here would overwrite it.
			continue
		}
		if l.StartTS != startTS {
			return fmt.Errorf("%w: committing %x for txn %d but it is held by txn %d",
				ErrKeyLocked, k, startTS, l.StartTS)
		}
		if err := x.Set(kv.WriteKey(pid, k, commitTS),
			WriteRecord{StartTS: startTS, Kind: l.Kind}.Encode()); err != nil {
			return err
		}
		if err := x.Delete(kv.LockKey(pid, k)); err != nil {
			return err
		}
	}
	return nil
}

// RollbackKeys aborts a transaction's keys, leaving a rollback record.
//
// The record is the point. Without it "no write record" is ambiguous between
// undecided and aborted, and a later reader would wait on a transaction that
// is never coming back.
func RollbackKeys(x *kv.Txn, pid uint32, keys [][]byte, startTS uint64) error {
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return err
		}
		if ok && l.StartTS != startTS {
			continue // someone else's lock: not ours to roll back
		}
		// The rollback record is written at start_ts, not at a commit
		// timestamp — an aborted transaction never got one.
		if err := x.Set(kv.WriteKey(pid, k, startTS),
			WriteRecord{StartTS: startTS, Kind: KindRollback}.Encode()); err != nil {
			return err
		}
		if ok {
			if err := x.Delete(kv.LockKey(pid, k)); err != nil {
				return err
			}
		}
		if err := x.Delete(kv.DataKey(pid, k, startTS)); err != nil {
			return err
		}
	}
	return nil
}

// ReadLock returns the lock on a key, if any.
func ReadLock(x *kv.Txn, pid uint32, key []byte) (Lock, bool, error) {
	v, err := x.Get(kv.LockKey(pid, key))
	if errors.Is(err, kv.ErrNotFound) {
		return Lock{}, false, nil
	}
	if err != nil {
		return Lock{}, false, err
	}
	l, err := DecodeLock(v)
	if err != nil {
		return Lock{}, false, err
	}
	return l, true, nil
}

// LatestWrite returns the newest commit or rollback record at or below atTS.
//
// One forward seek: keys carry complemented timestamps, so the first record
// at or after `userkey | ^atTS` is the newest visible one.
func LatestWrite(x *kv.Txn, pid uint32, key []byte, atTS uint64) (WriteRecord, uint64, bool, error) {
	var (
		rec   WriteRecord
		ts    uint64
		found bool
	)
	prefix := kv.WritePrefix(pid, key)
	err := x.ScanFrom(prefix, kv.WriteSeek(pid, key, atTS), func(k, v []byte) error {
		_, got, ok := kv.ParseVersionedKey(k)
		if !ok {
			return nil
		}
		r, derr := DecodeWriteRecord(v)
		if derr != nil {
			return derr
		}
		rec, ts, found = r, got, true
		return kv.ErrStopScan // the first hit IS the newest visible record
	})
	if err != nil && !errors.Is(err, kv.ErrStopScan) {
		return WriteRecord{}, 0, false, err
	}
	return rec, ts, found, nil
}

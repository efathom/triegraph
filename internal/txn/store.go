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
	// ErrAlreadyRolledBack means the transaction was rolled back before it
	// got to commit — by a resolver that found its lock past the TTL. It is
	// FINAL: the rollback record is what made the decision, and no later
	// commit may contradict it.
	ErrAlreadyRolledBack = errors.New("txn: transaction was already rolled back")
	// ErrAlreadyCommitted means a rollback arrived for a transaction that
	// has already committed this key. Also final, in the other direction.
	ErrAlreadyCommitted = errors.New("txn: transaction has already committed")
)

// Mutation is one key's intended change.
type Mutation struct {
	Key   []byte
	Value []byte
	Kind  Kind
}

// Prewrite stages locks and versions for a transaction on one partition.
//
// It runs at APPLY time, on every replica, from a replicated TxnCommand.
//
// It used to run as a closure through cluster.Node.Write, and the comment
// here claimed that meant it "executes once, on the leader". It did not:
// Node.Write simulates on whichever node the coordinator is sitting on,
// against whatever that node has applied, latched only against writers on
// that same node. So the two checks below — someone else holds the key,
// someone committed under us — were each decided from one node's private
// view, and two coordinators on two nodes both passed and the second
// overwrote the first. Running here instead puts every check in Raft log
// order, on state every replica agrees about.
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
		rec, commitTS, found, err := LatestWrite(x, pid, m.Key, ^uint64(0))
		if err != nil {
			return err
		}
		// Conflict 3: WE were already rolled back. The two checks above
		// both miss it: our lock is gone and a rollback is not a commit, so
		// without this the key prewrites again and the transaction is
		// resurrected over its own abort. commit2PC prewrites the primary
		// first, so a primary rolled back past its TTL would be re-staged
		// here and then committed in phase 2 — a torn transaction. The
		// rollback record is what makes the abort final; honour it.
		if found && rec.StartTS == startTS && rec.Kind == KindRollback {
			return fmt.Errorf("%w: %x, transaction %d", ErrAlreadyRolledBack, m.Key, startTS)
		}
		if found && commitTS > startTS {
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
//
// A key with NO lock is not self-explanatory, and treating it as one was a
// bug. The lock is gone either because a resolver rolled us FORWARD, which
// is this commit already done, or because a resolver rolled us BACK, which
// means the transaction is dead. The decision is in the write record; read it
// rather than guessing. Reporting success for the second case is how a
// cross-partition transaction tears: commit2PC treats the primary's commit as
// the point of no return and rolls its secondaries forward on the strength of
// it, so the secondaries land while the primary stays rolled back.
func CommitKeys(x *kv.Txn, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return err
		}
		if !ok {
			st, ts, derr := recordedDecision(x, pid, k, startTS)
			if derr != nil {
				return derr
			}
			if st != StatusCommitted {
				return fmt.Errorf("%w: %x, transaction %d", ErrAlreadyRolledBack, k, startTS)
			}
			if ts != commitTS {
				// A resolver rolls a key forward at the PRIMARY's commit
				// timestamp, which is this one. A different one means two
				// timestamps for one transaction, which is a torn
				// transaction however it got here.
				return fmt.Errorf(
					"%w: %x was committed at %d but this commit carries %d for transaction %d",
					ErrMalformedCommand, k, ts, commitTS, startTS)
			}
			continue // already rolled forward, at our timestamp
		}
		if l.StartTS != startTS {
			return fmt.Errorf("%w: committing %x for txn %d but it is held by txn %d",
				ErrKeyLocked, k, startTS, l.StartTS)
		}
		if l.Direct {
			// A direct lock carries its staged row; committing it here would
			// record the decision and drop the lock while the row never lands
			// — a committed transaction with a missing write.
			return fmt.Errorf("%w: %x holds a direct lock for transaction %d",
				ErrMalformedCommand, k, startTS)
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
//
// The mirror of CommitKeys' rule applies: a key with no lock has already been
// decided, and if that decision was COMMIT this rollback must refuse. It used
// to proceed — and, worse, delete DataKey(start_ts) — while the commit record
// still pointed at that version, so the next read of the key failed with "has
// a commit record but no version". A destroyed committed value is the most
// expensive way to lose a write.
func RollbackKeys(x *kv.Txn, pid uint32, keys [][]byte, startTS uint64) error {
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return err
		}
		if ok && l.StartTS != startTS {
			continue // someone else's lock: not ours to roll back
		}
		if !ok {
			st, _, derr := recordedDecision(x, pid, k, startTS)
			if derr != nil {
				return derr
			}
			if st == StatusCommitted {
				return fmt.Errorf("%w: %x, transaction %d", ErrAlreadyCommitted, k, startTS)
			}
			// Already rolled back, or never prewrote here. Writing the
			// record again says the same thing.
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

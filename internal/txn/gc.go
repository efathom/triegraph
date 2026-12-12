package txn

import (
	"encoding/binary"
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

// ErrSnapshotTooOld is returned by a read below the partition's safe
// point. The versions it would need may already be reclaimed, and
// answering from whatever survived would be a wrong answer that looks
// exactly like a right one.
var ErrSnapshotTooOld = errors.New("txn: read timestamp is below the GC safe point")

// SafePoint is how far GC has advanced in pid: no read below it is
// answered. Zero means GC has never run.
func SafePoint(x *kv.Txn, pid uint32) (uint64, error) {
	v, err := x.Get(kv.TxnGCSafePointKey(pid))
	if errors.Is(err, kv.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("%w: safe point is %d bytes, want 8", ErrCorruptRecord, len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}

// Reclaimed counts what one GC pass removed.
type Reclaimed struct {
	Writes int // commit and rollback records
	Data   int // data versions
}

// GC removes the versions of every key in pid that no reader at or above
// safePoint can ever observe.
//
// The rule, per key, walking commit records newest-first:
//
//   - Records ABOVE the safe point are live: a reader at the safe point
//     or later may need any of them. Kept.
//   - The NEWEST record at or below the safe point is what a reader
//     exactly at the safe point sees. Kept -- unless it is a delete, in
//     which case every such reader sees nothing, and the tombstone itself
//     can go with everything beneath it.
//   - Everything older than that is unreachable: no reader at or above
//     the safe point can walk past the newest visible record to reach
//     it. Removed, data version and all.
//   - Rollback records are holes, not answers, so they never count as the
//     newest visible record and are removed whenever they sit at or below
//     the safe point.
//
// Locks are never touched. A lock is an in-flight transaction, and
// deciding one is stale is lock resolution's job -- it knows about
// primaries and TTLs and this does not.
//
// The records it removes are also their transactions' decisions, and a lock
// left on another partition is resolved from its transaction's: with the
// record gone a committed transaction reads as rolled back. So the safe
// point is also the caller's promise that no lock anywhere still needs a
// decision at or below it; this cannot see the other partitions. See
// cluster.Node.decisionsSettled.
//
// The safe point is the caller's promise that no reader will use a
// timestamp below it. Zero reclaims nothing: it is the state before any
// reader has reported, and "nothing is pinned" must not be read as
// "everything may go".
//
// This is the algorithm TiKV runs on the same key layout; the layout was
// chosen so that this walk is one forward scan per key.
func GC(x *kv.Txn, pid uint32, safePoint uint64) (Reclaimed, error) {
	var out Reclaimed
	if safePoint == 0 {
		return out, nil
	}
	// Monotonic. A GC at a lower point than one already applied must not
	// un-refuse reads the higher one made unsafe, and there is nothing
	// below the recorded point left to reclaim anyway.
	cur, err := SafePoint(x, pid)
	if err != nil {
		return out, err
	}
	if safePoint <= cur {
		return out, nil
	}

	// One pass over the write family for the whole partition. Records
	// for one key are contiguous and newest-first (the timestamp is
	// complemented in the key), so a key's history is a run.
	var (
		curKey  []byte
		keptOne bool // the newest at-or-below-safePoint record has been seen for curKey
		doomed  []doomedRecord
	)
	flush := func() {
		curKey, keptOne = nil, false
	}
	err = x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagTxnWrite), func(k, v []byte) error {
		userKey, commitTS, ok := kv.ParseVersionedKey(k)
		if !ok {
			return nil
		}
		if string(userKey) != string(curKey) {
			flush()
			curKey = append([]byte(nil), userKey...)
		}
		if commitTS > safePoint {
			return nil // live for some reader at or above the safe point
		}
		rec, err := DecodeWriteRecord(v)
		if err != nil {
			return err
		}
		switch {
		case rec.Kind == KindRollback:
			// A hole. Never the newest visible record; always removable
			// once below the safe point.
			doomed = append(doomed, doomedRecord{write: append([]byte(nil), k...)})
		case !keptOne && rec.Kind == KindDelete:
			// The newest visible record is a tombstone: every reader at
			// or above the safe point sees nothing, so the tombstone and
			// everything beneath it can go.
			keptOne = true
			doomed = append(doomed, doomedRecord{write: append([]byte(nil), k...)})
		case !keptOne:
			// The newest visible record. A reader at the safe point
			// returns exactly this version, so it stays.
			keptOne = true
		default:
			// Older than the newest visible record: unreachable.
			d := doomedRecord{write: append([]byte(nil), k...)}
			if rec.Kind == KindPut {
				d.data = kv.DataKey(pid, userKey, rec.StartTS)
			}
			doomed = append(doomed, d)
		}
		return nil
	})
	if err != nil {
		return out, fmt.Errorf("txn: gc scan partition %d: %w", pid, err)
	}

	// The safe point is recorded in the SAME transaction as the deletes,
	// so a read can never observe reclaimed versions without also
	// observing the point that would have refused it.
	if err := x.Set(kv.TxnGCSafePointKey(pid),
		binary.BigEndian.AppendUint64(nil, safePoint)); err != nil {
		return out, err
	}

	// Deletes happen after the scan, not during it: mutating the keyspace
	// under a live iterator is undefined in Badger.
	for _, d := range doomed {
		if err := x.Delete(d.write); err != nil {
			return out, err
		}
		out.Writes++
		if d.data != nil {
			if err := x.Delete(d.data); err != nil && !errors.Is(err, kv.ErrNotFound) {
				return out, err
			}
			out.Data++
		}
	}
	return out, nil
}

type doomedRecord struct {
	write []byte
	data  []byte // nil for a rollback or a delete, which carry no data
}

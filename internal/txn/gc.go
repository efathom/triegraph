package txn

import (
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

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
	err := x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagTxnWrite), func(k, v []byte) error {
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

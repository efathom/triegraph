package txn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"triegraph/internal/kv"
)

// This file is the DIRECT mode of the two-phase commit: the transaction's
// rows land in the direct keyspace — the rows Cypher reads, versioned by
// Badger — instead of Percolator's data and write families, so a reader pays
// nothing per row. Only the lock and the decision use the transactional
// keyspace, and they reuse its lock slot and write records:
//
//   - a direct lock sits at LockKey(pid, row key) and carries the staged
//     operation itself (Kind, Value), because the direct keyspace has no
//     place to stage a value that readers would not see;
//   - the partition's counter deltas ride on exactly one of its locks (the
//     first in key order), so they are applied by whichever commit removes
//     that lock — the coordinator's or a resolver's — and never twice;
//   - the decision is a write record on the PRIMARY key only, exactly where
//     Percolator keeps it, so PrimaryStatus and recordedDecision read a direct
//     transaction's fate unchanged.
//
// Each step is a pure function of the partition's state and the replicated
// command, run at apply time on every replica (see command.go).

// ErrNoLock means a direct commit named a key that holds no lock of its
// transaction and has no committed decision to explain why. The transaction
// either never prewrote the key or was rolled back; either way there is
// nothing here to commit. A verdict: every replica reads the same state.
//
// On a SECONDARY partition a retried commit also lands here, because the
// decision lives with the primary and nothing on this partition records that
// the earlier attempt succeeded. The coordinator, which has already seen the
// primary commit, can treat it as done: a secondary is never rolled back once
// its primary has committed.
var ErrNoLock = errors.New("txn: key holds no lock of this transaction")

// The size bound on one partition's share of a direct transaction.
//
// A direct commit lands as a handful of Badger commits (see
// kv.Store.ApplyOpsVersionsFirst): the rows at commit_ts in one, and the
// lock removal, counters, decision and applied state at the store
// timestamp in another. Each must fit ONE Badger transaction, because a
// split one could be torn by a crash -- the lock gone and its counters
// never applied. The prewrite, which stages every byte the commit will
// write, is where that is decided, as a verdict at apply (ErrTxnTooLarge):
// refusing a commit instead would strand a transaction whose prewrite had
// already succeeded.
//
// Badger's single-transaction limit is 15% of the memtable in bytes and
// that over a skiplist node (96 bytes) in entries: 9.6 MiB and about
// 104,000 entries at internal/kv's 64 MiB memtable, the size every node
// opens its data store with. The bounds below are fixed constants, the same
// on every replica whatever its local options, and sit well inside that:
// 4 MiB by DirectTxnSize's estimate, which over-counts what any of the
// batches writes, and 16,384 entries, against at most entries+2 writes in
// any one of them.
const (
	MaxDirectTxnBytes   = 4 << 20
	MaxDirectTxnEntries = 16 << 10
)

// directEntryOverhead covers what DirectTxnSize does not count byte by byte
// for one write: the lock and write-record key prefixes, a lock record's
// fixed fields, the version Badger appends, and its per-entry metadata.
const directEntryOverhead = 64

// ErrTxnTooLarge means one partition's share of a direct transaction is
// over MaxDirectTxnBytes or MaxDirectTxnEntries. A verdict, reached from
// the command's bytes alone; retrying the same transaction cannot succeed,
// so the coordinator reports it rather than retrying.
var ErrTxnTooLarge = errors.New("txn: transaction is too large for one partition")

// DirectTxnSize estimates one partition's share of a direct transaction:
// the bytes its prewrite stages (and its commit later writes), and how many
// entries. Each mutation counts its key twice (lock slot and row), its
// value, and the primary its lock names; each counter its key and value.
func DirectTxnSize(muts []Mutation, counters []CounterDelta, primary []byte) (bytes, entries int) {
	for _, m := range muts {
		bytes += 2*len(m.Key) + len(m.Value) + len(primary) + directEntryOverhead
	}
	for _, c := range counters {
		bytes += 2*len(c.Key) + 8 + directEntryOverhead
	}
	return bytes, len(muts) + len(counters)
}

// CounterDelta is one commutative statistics counter's change. Counters are
// staged with the prewrite, applied with the commit of the lock carrying
// them, and never conflict-checked: they would make every pair of creates
// conflict.
type CounterDelta struct {
	Key   []byte
	Delta int64
}

// DirectPrewrite stages a transaction's mutations on one partition.
//
// Every key in muts and reads is checked: another transaction's lock rejects
// with ErrKeyLocked (as *ErrLockedAt, so the caller can resolve it), and a
// version newer than startTS rejects with ErrWriteConflict. So is every row
// of each vertex in vertices (see checkDirectVertex), whose PID this
// partition overrides. The partition's
// counter deltas are stored on the lock of the first mutated key in key
// order, as are the carried rows (this partition's catalog names), which
// the commit that removes that lock writes blind; both need a lock to ride
// on, so either with no mutations is refused. Reads are
// validated and never locked — that is what lets concurrent edge creates on
// one vertex proceed while a delete of it conflicts with each of them.
//
// Every check runs before any lock is staged. LatestVersion is not recorded
// in a read set and, inside an update transaction, can surface this
// transaction's own pending writes; checking all first keeps a lock staged
// for one key from being read back as a version of another, and leaves
// nothing staged when any key conflicts. A partition's share over the size
// bound (MaxDirectTxnBytes, MaxDirectTxnEntries) is refused first, with
// ErrTxnTooLarge.
func DirectPrewrite(x *kv.Txn, pid uint32, muts []Mutation, reads [][]byte, vertices []kv.VertexRead, counters []CounterDelta, carried []kv.Op, primary []byte, startTS, ttlMillis uint64) error {
	if len(muts) > 0 && len(primary) == 0 {
		return fmt.Errorf("%w: direct prewrite names no primary", ErrMalformedCommand)
	}
	if len(muts) == 0 && (len(counters) > 0 || len(carried) > 0) {
		return fmt.Errorf("%w: direct prewrite carries counters or rows but no mutations", ErrMalformedCommand)
	}
	for _, r := range carried {
		// Only this partition's catalog rows (statistics-family keys):
		// they land unlocked and unchecked, so nothing a reader or
		// another transaction contends may ride here.
		if len(r.Key) <= kv.HdrLen || binary.BigEndian.Uint32(r.Key) != pid || kv.Tag(r.Key[kv.PIDLen]) != kv.TagStats {
			return fmt.Errorf("%w: carried row %x is not a catalog row of partition %d", ErrMalformedCommand, r.Key, pid)
		}
	}
	size, n := DirectTxnSize(muts, counters, primary)
	size, n = size+carriedSize(carried), n+len(carried)
	if size > MaxDirectTxnBytes || n > MaxDirectTxnEntries {
		return fmt.Errorf("%w: partition %d: %d bytes in %d entries (%d of them carried catalog rows), bound %d bytes and %d entries",
			ErrTxnTooLarge, pid, size, n, len(carried), MaxDirectTxnBytes, MaxDirectTxnEntries)
	}
	for _, m := range muts {
		if m.Kind != KindPut && m.Kind != KindDelete {
			return fmt.Errorf("%w: direct mutation kind %v", ErrMalformedCommand, m.Kind)
		}
		if err := checkDirectKey(x, pid, m.Key, startTS); err != nil {
			return err
		}
		// A transaction rolled back past its TTL must not be revived by a
		// retried prewrite: the rollback record is what made it final.
		rolledBack, err := hasRollbackRecord(x, pid, m.Key, startTS)
		if err != nil {
			return err
		}
		if rolledBack {
			return fmt.Errorf("%w: %x, transaction %d", ErrAlreadyRolledBack, m.Key, startTS)
		}
	}
	for _, r := range reads {
		if err := checkDirectKey(x, pid, r, startTS); err != nil {
			return err
		}
	}
	for _, v := range vertices {
		if err := checkDirectVertex(x, pid, v, startTS); err != nil {
			return err
		}
	}
	// One lock per key, the last mutation of a repeated key winning, and the
	// deltas on the smallest key: a choice every replica makes identically.
	locks := make(map[string]Lock, len(muts))
	for _, m := range muts {
		l := Lock{
			Primary: primary, StartTS: startTS, Kind: m.Kind, TTLMillis: ttlMillis,
			Direct: true,
		}
		if m.Kind == KindPut {
			l.Value = m.Value
		}
		locks[string(m.Key)] = l
	}
	keys := make([]string, 0, len(locks))
	for k := range locks {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for i, k := range keys {
		l := locks[k]
		if i == 0 {
			l.Counters = counters
			l.Carried = carried
		}
		if err := x.Set(kv.LockKey(pid, []byte(k)), l.Encode()); err != nil {
			return err
		}
	}
	return nil
}

// carriedSize is carried rows' share of DirectTxnSize's estimate.
func carriedSize(carried []kv.Op) int {
	n := 0
	for _, r := range carried {
		n += 2*len(r.Key) + len(r.Val) + directEntryOverhead
	}
	return n
}

// checkDirectKey is prewrite's per-key conflict check.
func checkDirectKey(x *kv.Txn, pid uint32, key []byte, startTS uint64) error {
	l, ok, err := ReadLock(x, pid, key)
	if err != nil {
		return err
	}
	if ok && l.StartTS != startTS {
		return &ErrLockedAt{Lock: l, Key: append([]byte(nil), key...)}
	}
	// Our own lock means this is a retried prewrite; the version check
	// still holds, since a locked key gains no other writer.
	ts, found, err := x.LatestVersion(key)
	if err != nil {
		return err
	}
	if found && ts > startTS {
		return fmt.Errorf("%w: %x has a version at %d, after our start %d",
			ErrWriteConflict, key, ts, startTS)
	}
	return nil
}

// checkDirectVertex is prewrite's check of one vertex read: every row the
// vertex owns on this partition -- stub, properties, both adjacency halves
// and its label-index rows, or only the label rows for a labels-only read
// -- must have no version newer than startTS and no other transaction's
// lock.
//
// This is what keeps a vertex delete from leaving a row dangling. A
// dependent write (an edge to the vertex, a property, a label) validates
// the stub, which catches a delete that prewrote first; the delete must
// catch the other order itself, and the dependent write's rows are keys
// the delete never wrote. A lock on a label row is found by scanning the
// partition's label-index locks, not the counted labels: a label first
// given to any vertex by a transaction still in flight has no counter yet.
func checkDirectVertex(x *kv.Txn, pid uint32, v kv.VertexRead, startTS uint64) error {
	v.PID = pid
	key, ts, found, err := x.VertexVersionAfter(v, startTS)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: vertex %d: %x has a version at %d, after our start %d",
			ErrWriteConflict, v.VID, key, ts, startTS)
	}
	foreign := func(row []byte, l Lock) error {
		if l.StartTS == startTS {
			return nil // ours, from an earlier attempt of this prewrite
		}
		return &ErrLockedAt{Lock: l, Key: append([]byte(nil), row...)}
	}
	for _, prefix := range kv.VertexPrefixes(v) {
		if err := scanLocks(x, pid, prefix, foreign); err != nil {
			return err
		}
	}
	labels := kv.PartitionTagPrefix(pid, kv.TagLabelIndex)
	return scanLocks(x, pid, labels, func(row []byte, l Lock) error {
		if len(row) != len(labels)+2+8 || binary.BigEndian.Uint64(row[len(row)-8:]) != v.VID {
			return nil
		}
		return foreign(row, l)
	})
}

// scanLocks calls fn for every lock held on a row key under prefix, with
// that row key.
func scanLocks(x *kv.Txn, pid uint32, prefix []byte, fn func(row []byte, l Lock) error) error {
	slot := kv.LockKey(pid, nil)
	return x.ScanPrefix(kv.LockKey(pid, prefix), func(k, val []byte) error {
		l, err := DecodeLock(val)
		if err != nil {
			return err
		}
		return fn(k[len(slot):], l)
	})
}

// hasRollbackRecord reports whether key carries this transaction's rollback
// record. One point lookup: a rollback record sits at exactly startTS.
func hasRollbackRecord(x *kv.Txn, pid uint32, key []byte, startTS uint64) (bool, error) {
	v, err := x.Get(kv.WriteKey(pid, key, startTS))
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	w, err := DecodeWriteRecord(v)
	if err != nil {
		return false, err
	}
	return w.StartTS == startTS && w.Kind == KindRollback, nil
}

// DirectCommit commits a transaction's keys on one partition.
//
// It returns each key's staged operation as a row at Version=commitTS, for
// the caller to land in the same batch; it deletes the locks in x and applies
// the counter deltas stored on whichever of them carries some. When primary
// is set, this partition holds the primary
// key, and the decision (committed at commitTS) is recorded there — the
// point at which the transaction is decided.
//
// A key with no lock of this transaction is a retry if the decision is
// already recorded committed (no row, no error), and ErrNoLock otherwise.
// Deltas live on a lock, so a retry — which finds the lock gone — cannot
// apply them twice.
func DirectCommit(x *kv.Txn, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) ([]kv.Op, error) {
	if commitTS <= startTS {
		// recordedDecision's bounded walk relies on a commit record sitting
		// above its start timestamp.
		return nil, fmt.Errorf("%w: commit timestamp %d is not after start %d",
			ErrMalformedCommand, commitTS, startTS)
	}
	var (
		rows     []kv.Op
		recorded bool
		decided  bool
		status   Status
		statusTS uint64
	)
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return nil, err
		}
		if !ok || l.StartTS != startTS {
			if !decided {
				status, statusTS, err = directDecision(x, pid, keys, startTS)
				if err != nil {
					return nil, err
				}
				decided = true
			}
			if status != StatusCommitted {
				return nil, fmt.Errorf("%w: %x, transaction %d", ErrNoLock, k, startTS)
			}
			if statusTS != commitTS {
				return nil, fmt.Errorf(
					"%w: transaction %d was committed at %d but this commit carries %d",
					ErrMalformedCommand, startTS, statusTS, commitTS)
			}
			continue // already committed: a retry
		}
		if !l.Direct {
			return nil, fmt.Errorf("%w: %x holds a percolator lock for transaction %d",
				ErrMalformedCommand, k, startTS)
		}
		if l.IsPrimary(k) {
			if !primary {
				// Its rows would land with no decision recorded, and every
				// resolver would then read the transaction as rolled back.
				return nil, fmt.Errorf("%w: %x is transaction %d's primary but the commit is not marked primary",
					ErrMalformedCommand, k, startTS)
			}
			if err := x.Set(kv.WriteKey(pid, k, commitTS),
				WriteRecord{StartTS: startTS, Kind: l.Kind}.Encode()); err != nil {
				return nil, err
			}
			recorded = true
		}
		rows = append(rows, kv.Op{
			Key:     append([]byte(nil), k...),
			Val:     l.Value,
			Delete:  l.Kind == KindDelete,
			Version: commitTS,
		})
		if err := x.Delete(kv.LockKey(pid, k)); err != nil {
			return nil, err
		}
		for _, c := range l.Counters {
			if err := addCounter(x, c); err != nil {
				return nil, err
			}
		}
		for _, r := range l.Carried {
			if err := x.Set(r.Key, r.Val); err != nil {
				return nil, err
			}
		}
	}
	if len(rows) == 0 {
		return nil, nil // a retry: everything was already committed
	}
	if primary && !recorded {
		return nil, fmt.Errorf("%w: primary commit of transaction %d does not hold its primary key",
			ErrMalformedCommand, startTS)
	}
	return rows, nil
}

// directDecision reads a direct transaction's recorded decision from the
// keys of one command. Only the primary carries a record, and it is among
// the keys of the primary's partition; on any other partition this finds
// none and reports rolled back.
func directDecision(x *kv.Txn, pid uint32, keys [][]byte, startTS uint64) (Status, uint64, error) {
	for _, k := range keys {
		st, ts, err := recordedDecision(x, pid, k, startTS)
		if err != nil {
			return StatusPending, 0, err
		}
		if st == StatusCommitted {
			return st, ts, nil
		}
	}
	return StatusRolledBack, 0, nil
}

// addCounter applies one delta, saturating at zero like dropCounter: a
// statistic is never negative, and a wrap would read as an enormous count.
func addCounter(x *kv.Txn, c CounterDelta) error {
	var n uint64
	v, err := x.Get(c.Key)
	switch {
	case errors.Is(err, kv.ErrNotFound):
	case err != nil:
		return err
	case len(v) != 8:
		return fmt.Errorf("%w: counter %x is %d bytes, want 8", ErrCorruptRecord, c.Key, len(v))
	default:
		n = binary.BigEndian.Uint64(v)
	}
	if c.Delta >= 0 {
		n += uint64(c.Delta)
	} else if d := uint64(-(c.Delta + 1)) + 1; d >= n {
		n = 0
	} else {
		n -= d
	}
	return x.Set(c.Key, binary.BigEndian.AppendUint64(nil, n))
}

// DirectRollback aborts a transaction's keys on one partition, deleting its
// locks and with them any counter deltas they carry. When primary is set it also records the rollback — at startTS, as
// Percolator does — on every key of the command, which includes the
// primary: the record is what makes the abort final, so a late prewrite or
// commit of the same transaction is refused. Recording on every key rather
// than only the one whose lock names itself keeps that true when the
// primary's own prewrite never staged a lock.
//
// A key whose transaction has already committed refuses with
// ErrAlreadyCommitted; another transaction's lock is left alone.
func DirectRollback(x *kv.Txn, pid uint32, keys [][]byte, primary bool, startTS uint64) error {
	for _, k := range keys {
		l, ok, err := ReadLock(x, pid, k)
		if err != nil {
			return err
		}
		mine := ok && l.StartTS == startTS
		if mine && !l.Direct {
			return fmt.Errorf("%w: %x holds a percolator lock for transaction %d",
				ErrMalformedCommand, k, startTS)
		}
		if mine && l.IsPrimary(k) && !primary {
			return fmt.Errorf("%w: %x is transaction %d's primary but the rollback is not marked primary",
				ErrMalformedCommand, k, startTS)
		}
		if !mine {
			st, _, err := recordedDecision(x, pid, k, startTS)
			if err != nil {
				return err
			}
			if st == StatusCommitted {
				return fmt.Errorf("%w: %x, transaction %d", ErrAlreadyCommitted, k, startTS)
			}
		}
		if primary {
			if err := x.Set(kv.WriteKey(pid, k, startTS),
				WriteRecord{StartTS: startTS, Kind: KindRollback}.Encode()); err != nil {
				return err
			}
		}
		if mine {
			if err := x.Delete(kv.LockKey(pid, k)); err != nil {
				return err
			}
		}
	}
	return nil
}

// DirectLocks calls fn for every direct lock held in the partition, with the
// row key it locks. Percolator locks share the slot family and are skipped.
func DirectLocks(x *kv.Txn, pid uint32, fn func(key []byte, l Lock) error) error {
	prefix := kv.LockKey(pid, nil)
	return x.ScanPrefix(prefix, func(k, v []byte) error {
		l, err := DecodeLock(v)
		if err != nil {
			return err
		}
		if !l.Direct {
			return nil
		}
		return fn(k[len(prefix):], l)
	})
}

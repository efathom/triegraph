package kv

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	badger "github.com/dgraph-io/badger/v4"

	"triegraph/internal/blockedwrite"
)

// MaxBlockedWriteWait bounds how long a write waits out a DropPrefix.
//
// Badger blocks writes STORE-WIDE while DropPrefix runs, and this store holds
// every partition on the node — so a merge dropping one partition's keyspace
// makes concurrent applies on unrelated partitions fail with
// badger.ErrBlockedWrites. It is transient by construction: the drop
// finishes.
//
// Treating it as anything but transient is expensive in both directions. It
// used to be returned to raftx unmarked, which acked it to the proposer as a
// verdict while the applied index advanced anyway — so the entry's data was
// silently dropped on THIS replica while the others applied it, which is
// divergence, and the most likely explanation for the chaos gate's
// long-standing intermittent conservation failures. Once raftx learned to
// stop a group on an unmarked error it became the other extreme: partition 2
// STOPPED and will not recover, mid-run, because an unrelated partition was
// being merged.
const MaxBlockedWriteWait = blockedwrite.MaxWait

// retryWhileBlocked runs fn until it stops reporting blocked writes; see
// blockedwrite.Retry, which the Raft log store shares.
func retryWhileBlocked(fn func() error) error {
	return blockedwrite.Retry(fn)
}

// Op is one replicated key/value effect.
type Op struct {
	Key    []byte
	Val    []byte
	Delete bool
	// Version is the Badger version this op carries, on a managed store.
	// Set by the versioned dumps (a snapshot, an extracted range) so a row
	// moved or installed elsewhere keeps the history it had, and applied
	// by ApplyVersionedOps. Zero means "not versioned": the batch-level
	// timestamp applies, or none on an unmanaged store.
	Version uint64
}

// Simulate runs fn against a read-write transaction, records the effects, and
// DISCARDS the transaction without committing.
//
// This is the leader half of replication: the closure runs exactly once, on
// one node, and what crosses the wire is the list of writes it produced.
// Running the closure on every replica instead would have each of them
// allocate its own vertex ids and diverge on the first CREATE.
//
// Unmanaged stores only, matching Update: a managed store has no timestamp to
// read at until the TSO lands, and Badger's unmanaged transaction constructor
// panics there rather than returning an error.
func (s *Store) Simulate(fn func(*Txn) error) ([]Op, error) {
	ops, _, err := s.simulate(fn, false)
	return ops, err
}

// SimulateReads is Simulate, returning also what the closure READ, so the
// caller can replicate the reads alongside the effects and have every
// replica check them at apply time. That check is what makes a
// read-then-write closure sound against writers on OTHER nodes: the
// per-partition latch only excludes this node's.
func (s *Store) SimulateReads(fn func(*Txn) error) ([]Op, []Read, error) {
	return s.simulate(fn, true)
}

func (s *Store) simulate(fn func(*Txn) error, reads bool) ([]Op, []Read, error) {
	if s.managed {
		// A managed read needs an explicit timestamp, and the one this
		// wants is "everything committed so far": Simulate exists to run
		// a closure against current state and capture its effects, and
		// the caller holds a per-partition write lock across Simulate and
		// the propose precisely so that state cannot move underneath it.
		//
		// MaxUint64 is how Badger spells latest in managed mode. It is a
		// READ timestamp only; nothing is written at it.
		return s.simulateAt(math.MaxUint64, fn, reads)
	}
	t := s.db.NewTransaction(true)
	defer t.Discard()
	return runRecorded(&Txn{t: t, managed: s.managed}, fn, reads)
}

func (s *Store) simulateAt(readTs uint64, fn func(*Txn) error, reads bool) ([]Op, []Read, error) {
	t := s.db.NewTransactionAt(readTs, true)
	defer t.Discard()
	return runRecorded(&Txn{t: t, managed: s.managed}, fn, reads)
}

func runRecorded(x *Txn, fn func(*Txn) error, reads bool) ([]Op, []Read, error) {
	if reads {
		x.RecordReads()
	} else {
		x.Record()
	}
	if err := fn(x); err != nil {
		return nil, nil, err
	}
	return x.Ops(), x.Reads(), nil
}

// ApplyOps writes a recorded batch. It is the follower half: every replica,
// including the one that produced the batch, applies it when the Raft entry
// commits.
func (s *Store) ApplyOps(ops []Op) error {
	if len(ops) == 0 {
		return nil
	}
	if s.managed {
		return ErrManaged
	}
	return retryWhileBlocked(func() error {
		return s.write(func() error {
			wb := s.db.NewWriteBatch()
			defer wb.Cancel()
			for _, op := range ops {
				var err error
				if op.Delete {
					err = wb.Delete(op.Key)
				} else {
					err = wb.Set(op.Key, op.Val)
				}
				if err != nil {
					return err
				}
			}
			return wb.Flush()
		})
	})
}

// ApplyOpsAt is ApplyOps at an explicit commit timestamp, for a managed store.
// It falls back to ApplyOps when the store is unmanaged, so the apply path can
// call one function in either mode.
func (s *Store) ApplyOpsAt(commitTs uint64, ops []Op) error {
	if !s.managed {
		return s.ApplyOps(ops)
	}
	if len(ops) == 0 {
		return nil
	}
	return retryWhileBlocked(func() error {
		t := s.db.NewTransactionAt(commitTs, true)
		defer t.Discard()
		for _, op := range ops {
			var err error
			if op.Delete {
				err = t.Delete(op.Key)
			} else {
				err = t.Set(op.Key, op.Val)
			}
			if err != nil {
				return err
			}
		}
		return s.write(func() error { return t.CommitAt(commitTs, nil) })
	})
}

// ApplyVersionedOps writes each op at ITS OWN version on a managed store.
//
// This is what lets a moved or installed row keep the history it had.
// ApplyOpsAt stamps a whole batch with one timestamp, which is right for
// a fresh write and wrong for a copy: a replica installed from a snapshot
// of latest values would answer a read at an old timestamp differently
// from the peers it was copied from, which is the one thing managed mode
// exists to prevent.
//
// On an unmanaged store versions are meaningless and this is ApplyOps.
func (s *Store) ApplyVersionedOps(ops []Op) error {
	if !s.managed {
		return s.ApplyOps(ops)
	}
	if len(ops) == 0 {
		return nil
	}
	// Oldest version first. The write batch commits in pieces when it is
	// large, and the store may flush and compact between two of them. A
	// key's newer version, a tombstone above all, written in an earlier
	// piece than an older one can be compacted down and dropped alone once
	// it is below the discard point; the older version, written after it,
	// is then the key's value again. Written oldest first, no version is
	// ever written after one that supersedes it.
	ops = slices.Clone(ops)
	slices.SortStableFunc(ops, func(a, b Op) int { return cmp.Compare(a.Version, b.Version) })
	return retryWhileBlocked(func() error {
		return s.write(func() error {
			wb := s.db.NewManagedWriteBatch()
			defer wb.Cancel()
			for _, op := range ops {
				if op.Version == 0 {
					return fmt.Errorf("kv: versioned apply of %x carries no version", op.Key)
				}
				var err error
				if op.Delete {
					err = wb.DeleteAt(op.Key, op.Version)
				} else {
					err = wb.SetEntryAt(badger.NewEntry(op.Key, op.Val), op.Version)
				}
				if err != nil {
					return err
				}
			}
			return wb.Flush()
		})
	})
}

// DropPrefix removes every key under prefix.
//
// Badger's DropPrefix is a bulk operation that bypasses transactions, which
// is exactly what a snapshot install wants: it replaces a partition wholesale
// rather than accumulating one delete per key in a transaction that may not
// fit in memory.
//
// It is PHYSICAL, on either kind of store: every version under the
// prefix is gone, and a snapshot read in flight against it will not find
// what it was reading. That is the right tool for a snapshot install --
// the replica is abandoning its history by definition -- and for dropping
// a merge donor nothing routes to any more. It is the wrong tool for
// anything a reader at an older timestamp may still be routed to; that
// wants a versioned delete, which DeleteRangeAt provides.
func (s *Store) DropPrefix(prefix []byte) error {
	// Exclusive: no commit may be in flight when Badger stops the write
	// goroutine. See Store.dropMu.
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	s.dropMu.Lock()
	defer s.dropMu.Unlock()
	return s.db.DropPrefix(prefix)
}

// compile-time guard: the batch path is Badger's write batch, and a change in
// its availability should fail here rather than at run time.
var _ = (*badger.WriteBatch)(nil)

// ErrTxnTooBig is Badger's refusal of a batch larger than one transaction
// may be: 15% of the memtable in bytes, or that over a skiplist node's size
// in entries. ApplyOpsVersionsFirst returns it rather than split a batch.
var ErrTxnTooBig = badger.ErrTxnTooBig

// ApplyOpsVersionsFirst writes a batch in which some ops carry their own
// Version and the rest land at storeTS, on a managed store.
//
// It is NOT one atomic commit, and cannot be: Badger keeps a commit
// together across a crash (its transaction markers) only when every entry
// in it has the same version. So it is one atomic commit PER VERSION: each
// versioned group first, in ascending version order, and the unversioned
// ops at storeTS LAST. A crash part way leaves some versioned groups landed
// and the unversioned ops not. The caller makes that safe by putting
// whatever records the batch as applied among the unversioned ops, and by
// rewriting the same versioned ops on replay -- they then land again with
// identical bytes at identical versions.
//
// Every commit is built before any is made: a group over Badger's
// single-transaction limit refuses the whole batch with ErrTxnTooBig and
// lands nothing. It never splits a group into several commits, which is
// what ApplyVersionedOps's WriteBatch does and what made a large batch land
// in pieces.
//
// Within a group the last op on a key wins, as in ApplyOpsAt.
//
// On an unmanaged store versions are meaningless and this is ApplyOps.
func (s *Store) ApplyOpsVersionsFirst(storeTS uint64, ops []Op) error {
	if !s.managed {
		return s.ApplyOps(ops)
	}
	if len(ops) == 0 {
		return nil
	}
	if storeTS == 0 {
		return fmt.Errorf("kv: versioned apply carries no store timestamp")
	}
	groups := map[uint64][]Op{}
	for _, op := range ops {
		v := op.Version
		if v == 0 {
			v = storeTS
		}
		groups[v] = append(groups[v], op)
	}
	versions := make([]uint64, 0, len(groups))
	for v := range groups {
		if v != storeTS {
			versions = append(versions, v)
		}
	}
	slices.Sort(versions)
	if _, ok := groups[storeTS]; ok {
		versions = append(versions, storeTS) // last: see above
	}
	return retryWhileBlocked(func() error {
		txns := make([]*badger.Txn, 0, len(versions))
		defer func() {
			for _, t := range txns {
				t.Discard()
			}
		}()
		for _, v := range versions {
			t := s.db.NewTransactionAt(v, true)
			txns = append(txns, t)
			for _, op := range groups[v] {
				var err error
				if op.Delete {
					err = t.Delete(op.Key)
				} else {
					err = t.Set(op.Key, op.Val)
				}
				if err != nil {
					return fmt.Errorf("kv: versioned apply of %d ops at %d: %w", len(groups[v]), v, err)
				}
			}
		}
		return s.write(func() error {
			for i, t := range txns {
				if err := t.CommitAt(versions[i], nil); err != nil {
					return err
				}
			}
			return nil
		})
	})
}

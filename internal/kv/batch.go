package kv

import badger "github.com/dgraph-io/badger/v4"

// Op is one replicated key/value effect.
type Op struct {
	Key    []byte
	Val    []byte
	Delete bool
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
	if s.managed {
		return nil, ErrManaged
	}
	t := s.db.NewTransaction(true)
	defer t.Discard()
	x := &Txn{t: t}
	x.Record()
	if err := fn(x); err != nil {
		return nil, err
	}
	return x.Ops(), nil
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
	return t.CommitAt(commitTs, nil)
}

// DropPrefix removes every key under prefix.
//
// Badger's DropPrefix is a bulk operation that bypasses transactions, which
// is exactly what a snapshot install wants: it replaces a partition wholesale
// rather than accumulating one delete per key in a transaction that may not
// fit in memory.
func (s *Store) DropPrefix(prefix []byte) error {
	if s.managed {
		return ErrManaged
	}
	return s.db.DropPrefix(prefix)
}

// compile-time guard: the batch path is Badger's write batch, and a change in
// its availability should fail here rather than at run time.
var _ = (*badger.WriteBatch)(nil)

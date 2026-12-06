package raftdb

import (
	"encoding/binary"
	"errors"
	"fmt"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Append writes entries to the log, discarding any conflicting suffix first.
//
// Entries wholly at or below the truncation point are dropped: raft may resend
// them, and re-creating keys compaction already removed would resurrect a log
// prefix that FirstIndex says is gone.
func (s *Storage) Append(entries []*raftpb.Entry) error { return s.Save(nil, entries) }

// SetHardState persists term, vote and commit. raft requires this to be
// durable before the entries of the same Ready are acknowledged.
func (s *Storage) SetHardState(hs *raftpb.HardState) error { return s.Save(hs, nil) }

// Save persists one Ready's entries and hard state in ONE commit.
//
// Two commits leave a window a kill can land in, and the first Ready of a
// bootstrap is where it matters: its entries are the membership and its hard
// state is what commits them. Entries without that hard state read, on
// restart, as a node that never voted and has no membership -- a fresh one
// -- whose second bootstrap raft refuses ("can't bootstrap a nonempty
// Storage"), on that restart and every one after it.
//
// A Ready too large for one Badger transaction is written in several, the
// hard state in the last: a kill part-way then leaves entries without the
// hard state that follows them, which every Ready but a bootstrap survives.
// A bootstrap is a few hundred bytes.
func (s *Storage) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if hs == nil && len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var (
		deletes []uint64
		sets    []kvPair
		last    uint64
	)
	if len(entries) > 0 {
		first := entries[0].GetIndex()
		last = entries[len(entries)-1].GetIndex()
		switch {
		case last <= s.st.truncIndex:
			entries = nil // entirely compacted away
		case first <= s.st.truncIndex:
			entries = entries[s.st.truncIndex+1-first:]
			first = entries[0].GetIndex()
		}
		if len(entries) > 0 {
			if first > s.st.lastIndex+1 {
				return fmt.Errorf(
					"raftdb: group %d: appending at index %d would leave a hole after %d",
					s.group, first, s.st.lastIndex)
			}
			// Delete the conflicting suffix [first, lastIndex]. Writing over
			// the overlap is not enough: if the new log is SHORTER, the stale
			// tail stays and LastIndex keeps reporting entries from the
			// previous term.
			for i := first; i <= s.st.lastIndex; i++ {
				deletes = append(deletes, i)
			}
			for _, e := range entries {
				b, err := proto.Marshal(e)
				if err != nil {
					return err
				}
				sets = append(sets, kvPair{EntryKey(s.group, e.GetIndex()), b})
			}
		}
	}
	if hs != nil {
		b, err := proto.Marshal(hs)
		if err != nil {
			return err
		}
		sets = append(sets, kvPair{HardStateKey(s.group), b}) // last: see above
	}

	stage := func(set func(k, v []byte) error, del func(k []byte) error) error {
		for _, i := range deletes {
			if err := del(EntryKey(s.group, i)); err != nil {
				return err
			}
		}
		for _, p := range sets {
			if err := set(p.k, p.v); err != nil {
				return err
			}
		}
		return nil
	}
	err := s.db.Update(func(txn *badger.Txn) error { return stage(txn.Set, txn.Delete) })
	if errors.Is(err, badger.ErrTxnTooBig) {
		wb := s.db.NewWriteBatch()
		defer wb.Cancel()
		if err = stage(wb.Set, wb.Delete); err == nil {
			err = wb.Flush()
		}
	}
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		s.st.lastIndex = last
	}
	if hs != nil {
		s.hs = hs
	}
	return nil
}

type kvPair struct{ k, v []byte }

// SetConfState persists membership as of the last applied conf change. Without
// it a restart re-derives membership from an empty ConfState and the node
// believes it is in a group of one.
func (s *Storage) SetConfState(cs *raftpb.ConfState) error {
	if cs == nil {
		return nil
	}
	b, err := proto.Marshal(cs)
	if err != nil {
		return err
	}
	if err := s.put(ConfStateKey(s.group), b); err != nil {
		return err
	}
	s.mu.Lock()
	s.cs = cs
	s.mu.Unlock()
	return nil
}

// SetApplied records how far the state machine has durably progressed, so a
// restart resumes rather than re-applying the whole log.
func (s *Storage) SetApplied(index uint64) error {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	if err := s.put(AppliedKey(s.group), b[:]); err != nil {
		return err
	}
	s.mu.Lock()
	s.applied = index
	s.mu.Unlock()
	return nil
}

// ApplySnapshot replaces the log with a snapshot: the entries are gone, the
// truncation point moves to the snapshot's index, and membership comes from
// the snapshot's metadata.
func (s *Storage) ApplySnapshot(snap *raftpb.Snapshot) error {
	if snap == nil || raft.IsEmptySnap(snap) {
		return nil
	}
	md := snap.GetMetadata()
	s.mu.Lock()
	if md.GetIndex() <= s.st.truncIndex {
		s.mu.Unlock()
		return raft.ErrSnapOutOfDate
	}
	s.mu.Unlock()

	sb, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	tb, err := proto.Marshal(&raftpb.SnapshotMetadata{
		Index: proto.Uint64(md.GetIndex()),
		Term:  proto.Uint64(md.GetTerm()),
	})
	if err != nil {
		return err
	}
	var cb []byte
	if cs := md.GetConfState(); cs != nil {
		if cb, err = proto.Marshal(cs); err != nil {
			return err
		}
	}

	if err := s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Set(SnapshotKey(s.group), sb); err != nil {
			return err
		}
		if err := txn.Set(TruncKey(s.group), tb); err != nil {
			return err
		}
		if cb != nil {
			if err := txn.Set(ConfStateKey(s.group), cb); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// Entries are dropped after the metadata commits: a crash between the two
	// leaves entries that FirstIndex hides, which the next compaction sweeps.
	// The reverse order would leave a truncation point with no entries and no
	// snapshot to back it.
	if err := s.deleteEntries(0, md.GetIndex()); err != nil {
		return err
	}

	s.mu.Lock()
	s.st.truncIndex, s.st.truncTerm = md.GetIndex(), md.GetTerm()
	if s.st.lastIndex < md.GetIndex() {
		s.st.lastIndex = md.GetIndex()
	}
	s.snap = snap
	if cs := md.GetConfState(); cs != nil {
		s.cs = cs
	}
	s.mu.Unlock()
	return nil
}

// CreateSnapshot records a snapshot the application generated at index i.
// data is the state-machine payload (see internal/cluster/snapshot.go).
func (s *Storage) CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error) {
	s.mu.RLock()
	st, cur := s.st, s.snap
	s.mu.RUnlock()
	if cur != nil && i <= cur.GetMetadata().GetIndex() {
		return nil, raft.ErrSnapOutOfDate
	}
	if i > st.lastIndex {
		return nil, fmt.Errorf("raftdb: group %d: snapshot at %d is beyond last index %d",
			s.group, i, st.lastIndex)
	}
	term, err := s.Term(i)
	if err != nil {
		return nil, err
	}
	if cs == nil {
		_, cs, _ = s.InitialState()
	}
	snap := &raftpb.Snapshot{
		Data: data,
		Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(i), Term: proto.Uint64(term), ConfState: cs,
		},
	}
	b, err := proto.Marshal(snap)
	if err != nil {
		return nil, err
	}
	if err := s.put(SnapshotKey(s.group), b); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.snap = snap
	s.mu.Unlock()
	return snap, nil
}

// deleteEntries removes entry keys in [lo, hi].
func (s *Storage) deleteEntries(lo, hi uint64) error {
	wb := s.db.NewWriteBatch()
	defer wb.Cancel()
	return s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = EntryPrefix(s.group)
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(EntryKey(s.group, lo)); it.ValidForPrefix(opts.Prefix); it.Next() {
			idx, ok := ParseEntryIndex(it.Item().Key())
			if !ok || idx > hi {
				break
			}
			if err := wb.Delete(EntryKey(s.group, idx)); err != nil {
				return err
			}
		}
		return wb.Flush()
	})
}

func (s *Storage) put(key, val []byte) error {
	return s.db.Update(func(txn *badger.Txn) error { return txn.Set(key, val) })
}

// DropGroup removes every key belonging to a group — used when a partition
// moves off this node.
func (d *DB) DropGroup(group uint64) error {
	d.mu.Lock()
	delete(d.groups, group)
	d.mu.Unlock()
	if err := d.db.DropPrefix(GroupPrefix(group)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	return nil
}

package raftdb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/blockedwrite"
)

// Append writes entries to the log, discarding any conflicting suffix first.
//
// Entries wholly at or below the truncation point are dropped: raft may resend
// them, and re-creating keys compaction already removed would resurrect a log
// prefix that FirstIndex says is gone.
func (s *Storage) Append(entries []*raftpb.Entry) error { return s.Save(nil, nil, entries) }

// SetHardState persists term, vote and commit. raft requires this to be
// durable before the entries of the same Ready are acknowledged.
func (s *Storage) SetHardState(hs *raftpb.HardState) error { return s.Save(nil, hs, nil) }

// ApplySnapshot replaces the log with a snapshot: the entries are gone, the
// truncation point moves to the snapshot's index, and membership comes from
// the snapshot's metadata.
func (s *Storage) ApplySnapshot(snap *raftpb.Snapshot) error { return s.Save(snap, nil, nil) }

// ErrReadyTooBig is a snapshot Ready too large for one Badger transaction.
// It is refused rather than split: see Save.
var ErrReadyTooBig = errors.New("raftdb: a snapshot Ready does not fit in one transaction")

// Save persists one Ready -- its snapshot, its entries and its hard state --
// in ONE commit, and only then sweeps the entries a snapshot made obsolete.
//
// Any two of the three in separate commits leave a window a kill can land
// in, and two of those windows are permanent:
//
//   - A bootstrap's membership entries without the hard state committing
//     them read, on restart, as a node that never voted and has no
//     membership -- a fresh one -- whose second bootstrap raft refuses
//     ("can't bootstrap a nonempty Storage").
//   - A snapshot's truncation point N beside the previous hard state, whose
//     Commit is below N, makes raft panic on restart ("state.commit is out
//     of range").
//
// A Ready too large for one Badger transaction (tens of thousands of
// entries: values over the value threshold count only as pointers) is
// handled by what it carries. Without a snapshot it is written as several
// commits in an order that leaves a valid log after a kill at any point:
// the conflicting suffix deleted from the top down, then the new entries
// from the bottom up, then the hard state. A crash before the hard state is
// a Ready that was never persisted -- nothing from it was sent, so nothing
// was promised -- except on a bootstrap, which is a few hundred bytes and
// always fits. With a snapshot no split order is safe. The one part that
// can grow without bound -- the stale tail above N the snapshot discards --
// is deleted first, on its own, and the snapshot saved after it; anything
// still too big is refused with ErrReadyTooBig and the group stops. A raft
// snapshot message carries no entries, so that needs one Ready to batch a
// snapshot with that many.
func (s *Storage) Save(snap *raftpb.Snapshot, hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if snap != nil && raft.IsEmptySnap(snap) {
		snap = nil
	}
	if snap == nil && hs == nil && len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(snap, hs, entries, true)
}

// saveLocked is Save under s.mu. trimTail allows the one retry that
// deletes a snapshot's stale tail ahead of it; see the ErrTxnTooBig case.
func (s *Storage) saveLocked(snap *raftpb.Snapshot, hs *raftpb.HardState, entries []*raftpb.Entry, trimTail bool) error {
	// The log's boundaries as they will be once this commits.
	st := s.st
	var (
		puts    []kvPair // snapshot metadata, then entries ascending
		deletes []uint64 // descending
	)
	if snap != nil {
		md := snap.GetMetadata()
		if md.GetIndex() <= st.truncIndex {
			return raft.ErrSnapOutOfDate
		}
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
		puts = append(puts, kvPair{SnapshotKey(s.group), sb}, kvPair{TruncKey(s.group), tb})
		if cs := md.GetConfState(); cs != nil {
			cb, err := proto.Marshal(cs)
			if err != nil {
				return err
			}
			puts = append(puts, kvPair{ConfStateKey(s.group), cb})
		}
		// The snapshot replaces the WHOLE log, the tail above N included.
		// raft restores one only when its own entry at N disagrees, so
		// what lies above N is from a history the cluster abandoned; kept,
		// raft reads it back as its own log and votes on its terms. Top
		// down, like every delete here.
		for i := st.lastIndex; i > md.GetIndex(); i-- {
			deletes = append(deletes, i)
		}
		st.truncIndex, st.truncTerm = md.GetIndex(), md.GetTerm()
		st.lastIndex = md.GetIndex()
	}
	if len(entries) > 0 {
		first, last := entries[0].GetIndex(), entries[len(entries)-1].GetIndex()
		switch {
		case last <= st.truncIndex:
			entries = nil // entirely compacted away
		case first <= st.truncIndex:
			entries = entries[st.truncIndex+1-first:]
			first = entries[0].GetIndex()
		}
		if len(entries) > 0 {
			if first > st.lastIndex+1 {
				return fmt.Errorf(
					"raftdb: group %d: appending at index %d would leave a hole after %d",
					s.group, first, st.lastIndex)
			}
			// The whole conflicting suffix [first, lastIndex] goes, not just
			// what the new entries fail to overwrite: overwritten in place,
			// a split commit could leave new-term entries followed by
			// old-term ones. Top down, so any prefix of the deletes leaves
			// a shorter contiguous log rather than a hole.
			for i := st.lastIndex; i >= first; i-- {
				deletes = append(deletes, i)
			}
			for _, e := range entries {
				b, err := proto.Marshal(e)
				if err != nil {
					return err
				}
				puts = append(puts, kvPair{EntryKey(s.group, e.GetIndex()), b})
			}
			st.lastIndex = last
		}
	}
	var hb []byte
	if hs != nil {
		var err error
		if hb, err = proto.Marshal(hs); err != nil {
			return err
		}
	}

	// Snapshot metadata, then deletes, then entries, then the hard state:
	// in one transaction the order is moot, and split it is the order the
	// comment above relies on.
	nMeta := len(puts) - len(entries)
	stage := func(set func(k, v []byte) error, del func(k []byte) error) error {
		for _, p := range puts[:nMeta] {
			if err := set(p.k, p.v); err != nil {
				return err
			}
		}
		for _, i := range deletes {
			if err := del(EntryKey(s.group, i)); err != nil {
				return err
			}
		}
		for _, p := range puts[nMeta:] {
			if err := set(p.k, p.v); err != nil {
				return err
			}
		}
		if hb != nil {
			return set(HardStateKey(s.group), hb)
		}
		return nil
	}
	err := s.write(func() error {
		return s.db.Update(func(txn *badger.Txn) error { return stage(txn.Set, txn.Delete) })
	})
	if errors.Is(err, badger.ErrTxnTooBig) {
		if snap != nil {
			n := snap.GetMetadata().GetIndex()
			if trimTail && s.st.lastIndex > n {
				// The stale tail above N alone can exceed a transaction,
				// and refusing would meet the same tail on every retry of
				// the same snapshot. It goes first, on its own, top down:
				// raft restores only when its entry at N disagrees, so the
				// tail is an abandoned history that can never commit, and
				// any prefix of top-down deletes leaves a contiguous log
				// ending at or above N. Then the snapshot, without it.
				if err := s.deleteTailLocked(n); err != nil {
					return err
				}
				return s.saveLocked(snap, hs, entries, false)
			}
			return fmt.Errorf("%w: group %d, snapshot at %d with %d entries",
				ErrReadyTooBig, s.group, n, len(entries))
		}
		err = s.write(func() error {
			wb := s.db.NewWriteBatch()
			defer wb.Cancel()
			if err := stage(wb.Set, wb.Delete); err != nil {
				return err
			}
			return wb.Flush()
		})
	}
	if err != nil {
		return err
	}
	s.st = st
	if hs != nil {
		s.hs = hs
	}
	if snap != nil {
		s.setSnapLocked(snap)
		if cs := snap.GetMetadata().GetConfState(); cs != nil {
			s.cs = cs
		}
		// The entries the snapshot covers go after it commits: FirstIndex
		// already hides them, and a crash before the sweep leaves keys the
		// next compaction removes. Swept before the metadata, a crash would
		// leave a log missing entries with no snapshot to stand for them.
		if err := s.deleteEntries(0, snap.GetMetadata().GetIndex()); err != nil {
			return err
		}
	}
	return nil
}

type kvPair struct{ k, v []byte }

// ResetLog discards every entry of a log that no hard state ever covered:
// the half-written bootstrap an older binary left when killed between its
// entries and its hard state. It refuses any other log. See raftx.StartGroup
// for why discarding is safe.
func (s *Storage) ResetLog() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hs != nil && !raft.IsEmptyHardState(s.hs) {
		return fmt.Errorf("raftdb: group %d: refusing to reset a log with a hard state", s.group)
	}
	if s.st.truncIndex != 0 || s.snap != nil {
		return fmt.Errorf("raftdb: group %d: refusing to reset a log with a snapshot", s.group)
	}
	if err := s.deleteEntries(0, s.st.lastIndex); err != nil {
		return err
	}
	s.st.lastIndex = 0
	return nil
}

// SetConfState persists membership as of the last applied conf change. Without
// it a restart re-derives membership from an empty ConfState and the node
// believes it is in a group of one.
//
// With it, in the same transaction, go confVer, the group's count of applied
// membership changes, and at, the index it was reached at: a restart must
// not count again a change it replays, nor lose the count a copy carried.
func (s *Storage) SetConfState(cs *raftpb.ConfState, confVer, at uint64) error {
	if cs == nil {
		return nil
	}
	b, err := proto.Marshal(cs)
	if err != nil {
		return err
	}
	var v [16]byte
	binary.BigEndian.PutUint64(v[:8], confVer)
	binary.BigEndian.PutUint64(v[8:], at)
	if err := s.write(func() error {
		return s.db.Update(func(txn *badger.Txn) error {
			if err := txn.Set(ConfStateKey(s.group), b); err != nil {
				return err
			}
			return txn.Set(ConfVerKey(s.group), v[:])
		})
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.cs = cs
	s.confVer, s.confVerAt = confVer, at
	s.mu.Unlock()
	return nil
}

// ConfVer returns what SetConfState last persisted: the group's count of
// applied membership changes and the index it was reached at. 0 at 0 when
// none was, including in a store written before it was kept.
func (s *Storage) ConfVer() (confVer, at uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.confVer, s.confVerAt
}

// SetConfVerProvisional marks the group's ConfVer as a provisional count,
// or as exact again. The mark survives restarts, and a conf change does not
// clear it: a count that started from a guess stays a guess, however far
// it is carried, until something exact replaces it.
func (s *Storage) SetConfVerProvisional(on bool) error {
	if err := s.write(func() error {
		return s.db.Update(func(txn *badger.Txn) error {
			if on {
				return txn.Set(ProvisionalConfVerKey(s.group), []byte{1})
			}
			return txn.Delete(ProvisionalConfVerKey(s.group))
		})
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.provisional = on
	s.mu.Unlock()
	return nil
}

// ConfVerProvisional reports what SetConfVerProvisional last persisted.
func (s *Storage) ConfVerProvisional() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.provisional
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
	s.setSnapLocked(snap)
	s.mu.Unlock()
	return snap, nil
}

// SetSnapshotData rewrites the stored snapshot's payload, keeping its
// metadata. It does nothing when there is no snapshot. raftx uses it to drop
// the payload of a legacy snapshot once copies are built on demand.
func (s *Storage) SetSnapshotData(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap == nil || raft.IsEmptySnap(s.snap) {
		return nil
	}
	snap := &raftpb.Snapshot{Data: data, Metadata: s.snap.GetMetadata()}
	b, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	if err := s.put(SnapshotKey(s.group), b); err != nil {
		return err
	}
	s.setSnapLocked(snap)
	return nil
}

// deleteTailLocked removes the entries above n, from the top down, in as
// many commits as they take, and moves lastIndex down with them.
func (s *Storage) deleteTailLocked(n uint64) error {
	if err := s.write(func() error {
		wb := s.db.NewWriteBatch()
		defer wb.Cancel()
		for i := s.st.lastIndex; i > n; i-- {
			if err := wb.Delete(EntryKey(s.group, i)); err != nil {
				return err
			}
		}
		return wb.Flush()
	}); err != nil {
		return err
	}
	s.st.lastIndex = n
	return nil
}

// deleteEntries removes entry keys in [lo, hi].
func (s *Storage) deleteEntries(lo, hi uint64) error {
	return s.write(func() error { return s.deleteEntriesOnce(lo, hi) })
}

func (s *Storage) deleteEntriesOnce(lo, hi uint64) error {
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
	return s.write(func() error {
		return s.db.Update(func(txn *badger.Txn) error { return txn.Set(key, val) })
	})
}

// maxBlockedWait bounds a write's wait for a drop. A variable for tests.
var maxBlockedWait = blockedwrite.MaxWait

// write runs one of the store's writes. Every write goes through here.
//
// This store holds every group's log on the node, and Badger blocks writes
// to the whole store while DropGroup's DropPrefix runs: a write to another
// group meanwhile fails with badger.ErrBlockedWrites, and raftx stops a
// group whose log write fails, for good. So a write waits the drop out
// (blockedwrite.Retry), as the data store's do.
//
// And it holds the drop guard while it runs, which DropGroup takes
// exclusively: Badger's DropPrefix stops the write goroutine before it
// waits for the commits in flight, and a commit stranded that way never
// finishes, which hangs the drop and every later read and write (see
// kv.Store's dropMu, where it was seen). With the guard, no commit is in
// flight when a drop starts; a write that comes during one waits on the
// guard, not on Badger, and gives up with blocked writes once
// maxBlockedWait has passed. The retry also covers a block the guard does
// not see, such as the store closing.
func (s *Storage) write(fn func() error) error {
	// One deadline for the whole wait: for the drop guard, and for Badger's
	// block. The guard is tried, not waited on, so that a drop that hangs
	// fails the write after the bound rather than stalling it, and every
	// other write on the node, for good.
	return blockedwrite.RetryUntil(time.Now().Add(maxBlockedWait), func() error {
		if !s.drop.TryRLock() {
			return fmt.Errorf("raftdb: group %d: a log drop is running: %w", s.group, badger.ErrBlockedWrites)
		}
		defer s.drop.RUnlock()
		return fn()
	})
}

// DropGroup removes every key belonging to a group — used when a partition
// moves off this node.
func (d *DB) DropGroup(group uint64) error {
	d.mu.Lock()
	delete(d.groups, group)
	d.mu.Unlock()
	// Exclusive against every write (see Storage.write), so it never
	// meets a write of its own making: no other drop or write is in
	// flight, and the block it sets is lifted before it returns.
	d.drop.Lock()
	err := d.db.DropPrefix(GroupPrefix(group))
	d.drop.Unlock()
	if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	return nil
}

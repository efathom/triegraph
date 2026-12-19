package raftdb

import (
	"errors"
	"fmt"
	"sync"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// DB is the node's Raft log store: one Badger instance shared by every group.
type DB struct {
	db *badger.DB
	// drop orders DropGroup against every write; see Storage.write.
	drop *sync.RWMutex

	mu     sync.Mutex
	groups map[uint64]*Storage
}

// Open opens (or creates) the Raft log store at dir.
//
// SyncWrites is ON and non-negotiable. Raft's durability contract is that a
// persisted entry survives a crash; with it off, a leader can acknowledge a
// commit, lose power, and come back having forgotten an entry a follower
// already has — which is divergence, not data loss, and no amount of later
// repair fixes it.
func Open(dir string) (*DB, error) { return openWith(dir, nil) }

// Sizes bounds the memory a raft log's store takes: its block cache, its
// memtables and how many of them wait to be flushed before writes stall. A
// zero keeps Badger's default (256 MiB, 64 MiB and 5).
type Sizes struct {
	BlockCacheSize, MemTableSize int64
	NumMemtables                 int
}

// OpenSized is Open with the store's memory sized. Several nodes in one
// process, as the cluster tests run them, each take Badger's defaults
// otherwise, and a raft log full of large entries flushes 64 MiB memtables
// that a test measuring memory cannot afford.
func OpenSized(dir string, sz Sizes) (*DB, error) {
	return openWith(dir, func(o badger.Options) badger.Options {
		if sz.BlockCacheSize > 0 {
			o = o.WithBlockCacheSize(sz.BlockCacheSize)
		}
		if sz.MemTableSize > 0 {
			o = o.WithMemTableSize(sz.MemTableSize)
		}
		if sz.NumMemtables > 0 {
			o = o.WithNumMemtables(sz.NumMemtables)
		}
		return o
	})
}

// openWith is Open with a hook over the Badger options, for tests that need
// a transaction limit small enough to reach.
func openWith(dir string, tweak func(badger.Options) badger.Options) (*DB, error) {
	if dir == "" {
		return nil, errors.New("raftdb: a directory is required; the Raft log cannot be in memory")
	}
	opts := badger.DefaultOptions(dir).
		WithSyncWrites(true).
		WithNumVersionsToKeep(1).
		WithLogger(nil)
	if tweak != nil {
		opts = tweak(opts)
	}
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("raftdb: open %s: %w", dir, err)
	}
	return &DB{db: db, drop: &sync.RWMutex{}, groups: map[uint64]*Storage{}}, nil
}

func (d *DB) Close() error { return d.db.Close() }

// Storage returns the raft.Storage for a group, loading its cached index
// state from disk on first use. Repeated calls return the same instance:
// two Storages over one group would each cache their own idea of LastIndex.
func (d *DB) Storage(group uint64) (*Storage, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s, ok := d.groups[group]; ok {
		return s, nil
	}
	s := &Storage{db: d.db, drop: d.drop, group: group, pin: ^uint64(0)}
	if err := s.load(); err != nil {
		return nil, err
	}
	d.groups[group] = s
	return s, nil
}

// lookup returns a group's Storage without registering the group: the one
// in use if there is one, else a throwaway loaded from disk. A caller
// judging a group this node may not host uses it, since Storage would add
// the group to the set the log GC walks and cache a Storage nothing owns.
func (d *DB) lookup(group uint64) (*Storage, error) {
	d.mu.Lock()
	s, ok := d.groups[group]
	d.mu.Unlock()
	if ok {
		return s, nil
	}
	s = &Storage{db: d.db, drop: d.drop, group: group, pin: ^uint64(0)}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

// FirstIndex returns a group's first log index without registering the
// group (see lookup).
func (d *DB) FirstIndex(group uint64) (uint64, error) {
	s, err := d.lookup(group)
	if err != nil {
		return 0, err
	}
	return s.FirstIndex()
}

// SnapshotID returns the index and term of a group's newest snapshot
// record, zero if it has none, without registering the group (see lookup).
func (d *DB) SnapshotID(group uint64) (index, term uint64, err error) {
	s, err := d.lookup(group)
	if err != nil {
		return 0, 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap.GetMetadata().GetIndex(), s.snap.GetMetadata().GetTerm(), nil
}

// Storage implements raft.Storage for one group.
//
// FirstIndex, LastIndex and Term run on nearly every Ready, so they are served
// from `st` rather than from Badger; only Entries and Snapshot read the store.
type Storage struct {
	db    *badger.DB
	drop  *sync.RWMutex
	group uint64

	mu sync.RWMutex
	st indexState
	hs *raftpb.HardState
	cs *raftpb.ConfState
	// confVer and confVerAt are the group's count of applied membership
	// changes and the index it was reached at (see SetConfState).
	confVer, confVerAt uint64
	// provisional marks confVer as a provisional count (see
	// SetConfVerProvisional).
	provisional bool
	// applied is the index the state machine has durably applied. It is
	// advanced by the apply loop, not by raft.
	applied uint64
	// snap is the newest snapshot's metadata: its payload stays on disk
	// (see Snapshot), and snapSize is how big it is.
	snap     *raftpb.Snapshot
	snapSize int
	// pin is the lowest index a follower still needs; the GC loop never
	// truncates past it. See PinLog.
	pin uint64
}

// indexState is the log's boundaries. truncIndex/truncTerm describe the last
// entry compaction discarded — raft still asks for its term.
type indexState struct {
	truncIndex uint64
	truncTerm  uint64
	lastIndex  uint64
}

var _ raft.Storage = (*Storage)(nil)

// load reads the cached state from Badger. An absent group is an empty log:
// first index 1, last index 0, dummy term 0 — the same shape MemoryStorage
// starts in.
func (s *Storage) load() error {
	return s.db.View(func(txn *badger.Txn) error {
		if err := getProto(txn, TruncKey(s.group), func(b []byte) error {
			var t raftpb.SnapshotMetadata
			if err := proto.Unmarshal(b, &t); err != nil {
				return err
			}
			s.st.truncIndex, s.st.truncTerm = t.GetIndex(), t.GetTerm()
			return nil
		}); err != nil {
			return err
		}
		if err := getProto(txn, HardStateKey(s.group), func(b []byte) error {
			var hs raftpb.HardState
			if err := proto.Unmarshal(b, &hs); err != nil {
				return err
			}
			s.hs = &hs
			return nil
		}); err != nil {
			return err
		}
		if err := getProto(txn, ConfStateKey(s.group), func(b []byte) error {
			var cs raftpb.ConfState
			if err := proto.Unmarshal(b, &cs); err != nil {
				return err
			}
			s.cs = &cs
			return nil
		}); err != nil {
			return err
		}
		if err := getProto(txn, SnapshotKey(s.group), func(b []byte) error {
			var sn raftpb.Snapshot
			if err := proto.Unmarshal(b, &sn); err != nil {
				return err
			}
			s.setSnapLocked(&sn)
			return nil
		}); err != nil {
			return err
		}
		if err := getProto(txn, ConfVerKey(s.group), func(b []byte) error {
			if len(b) != 16 {
				return fmt.Errorf("raftdb: conf version is %d bytes, want 16", len(b))
			}
			s.confVer, s.confVerAt = beUint64(b[:8]), beUint64(b[8:])
			return nil
		}); err != nil {
			return err
		}
		if _, err := txn.Get(ProvisionalConfVerKey(s.group)); err == nil {
			s.provisional = true
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if err := getProto(txn, AppliedKey(s.group), func(b []byte) error {
			if len(b) != 8 {
				return fmt.Errorf("raftdb: applied index is %d bytes, want 8", len(b))
			}
			s.applied = beUint64(b)
			return nil
		}); err != nil {
			return err
		}
		// The last index is the highest entry key present, or the truncation
		// point when the log is empty.
		s.st.lastIndex = s.st.truncIndex
		opts := badger.DefaultIteratorOptions
		opts.Reverse = true
		opts.PrefetchValues = false
		opts.Prefix = EntryPrefix(s.group)
		it := txn.NewIterator(opts)
		defer it.Close()
		// Seek to the highest possible key under the prefix and walk back one.
		it.Seek(EntryKey(s.group, ^uint64(0)))
		if it.ValidForPrefix(opts.Prefix) {
			if idx, ok := ParseEntryIndex(it.Item().Key()); ok && idx > s.st.lastIndex {
				s.st.lastIndex = idx
			}
		}
		return nil
	})
}

// getProto calls fn with the value at key, or does nothing when absent.
func getProto(txn *badger.Txn, key []byte, fn func([]byte) error) error {
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return item.Value(fn)
}

func beUint64(b []byte) uint64 {
	var n uint64
	for _, c := range b {
		n = n<<8 | uint64(c)
	}
	return n
}

// InitialState returns the persisted HardState and ConfState. A nil HardState
// means none was ever written, which raft reads as "empty".
//
// Both come back as deep copies: raft keeps the ConfState it is handed and
// mutates it as membership changes, so sharing the pointer would let raft
// rewrite this store's cached state without a persist — and a restart would
// then re-derive membership from bytes that no longer match what raft ran.
func (s *Storage) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cs := s.cs
	if cs == nil {
		// The interface requires a non-nil ConfState even when none is
		// persisted; returning nil panics inside raft's bootstrap.
		cs = &raftpb.ConfState{}
	}
	// proto.Clone on a nil message does not round-trip to nil through the
	// type assertion, so the absent-HardState case keeps its explicit nil.
	var hs *raftpb.HardState
	if s.hs != nil {
		hs = proto.Clone(s.hs).(*raftpb.HardState)
	}
	return hs, proto.Clone(cs).(*raftpb.ConfState), nil
}

func (s *Storage) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st.truncIndex + 1, nil
}

func (s *Storage) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st.lastIndex, nil
}

// Applied reports the index the state machine has durably applied.
func (s *Storage) Applied() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}

// setSnapLocked records snap as the newest snapshot, keeping its metadata
// and size and not its payload. Caller holds mu, or owns s.
func (s *Storage) setSnapLocked(snap *raftpb.Snapshot) {
	s.snap = &raftpb.Snapshot{Metadata: snap.GetMetadata()}
	s.snapSize = len(snap.GetData())
}

// SnapshotInfo is the newest snapshot's index and payload size.
func (s *Storage) SnapshotInfo() (uint64, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap.GetMetadata().GetIndex(), s.snapSize
}

// PinLog keeps truncation from discarding any entry above index: the
// leader's slowest active follower needs them. ^uint64(0) (raftx.NoPin)
// pins nothing.
func (s *Storage) PinLog(index uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pin = index
}

// pinned is the index truncation may not pass.
func (s *Storage) pinned() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pin
}

// SnapshotIndex is the index of the newest snapshot, 0 when there is none.
func (s *Storage) SnapshotIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap.GetMetadata().GetIndex()
}

func (s *Storage) Term(i uint64) (uint64, error) {
	s.mu.RLock()
	st := s.st
	s.mu.RUnlock()
	return s.termAt(st, i)
}

// termAt is Term against the log boundaries st.
func (s *Storage) termAt(st indexState, i uint64) (uint64, error) {
	switch {
	case i < st.truncIndex:
		return 0, raft.ErrCompacted
	case i == st.truncIndex:
		return st.truncTerm, nil
	case i > st.lastIndex:
		return 0, raft.ErrUnavailable
	}
	var term uint64
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(EntryKey(s.group, i))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return raft.ErrUnavailable
		}
		if err != nil {
			return err
		}
		return item.Value(func(b []byte) error {
			var e raftpb.Entry
			if err := proto.Unmarshal(b, &e); err != nil {
				return err
			}
			term = e.GetTerm()
			return nil
		})
	})
	return term, err
}

// Entries returns [lo, hi) subject to maxSize, always yielding at least one
// entry when the range is non-empty.
func (s *Storage) Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error) {
	s.mu.RLock()
	st := s.st
	s.mu.RUnlock()
	if lo <= st.truncIndex {
		return nil, raft.ErrCompacted
	}
	if hi > st.lastIndex+1 {
		return nil, raft.ErrUnavailable
	}
	if lo >= hi {
		return nil, nil
	}
	out := make([]*raftpb.Entry, 0, hi-lo)
	var size uint64
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = EntryPrefix(s.group)
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(EntryKey(s.group, lo)); it.ValidForPrefix(opts.Prefix); it.Next() {
			idx, ok := ParseEntryIndex(it.Item().Key())
			if !ok || idx >= hi {
				break
			}
			// A hole means the log is not what the cached state claims.
			// Reporting ErrUnavailable lets raft fall back to a snapshot
			// instead of proceeding on a log with a gap in it.
			if idx != lo+uint64(len(out)) {
				return raft.ErrUnavailable
			}
			var e raftpb.Entry
			if err := it.Item().Value(func(b []byte) error {
				return proto.Unmarshal(b, &e)
			}); err != nil {
				return err
			}
			size += uint64(len(e.GetData()))
			// "at least one entry" — the size cap applies from the second on.
			if len(out) > 0 && size > maxSize {
				break
			}
			out = append(out, &e)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, raft.ErrUnavailable
	}
	return out, nil
}

// Snapshot returns the most recent snapshot.
//
// When there is none, the answer is ErrSnapshotTemporarilyUnavailable and NOT
// an empty snapshot. The distinction crashes the process: raft asks for a
// snapshot when a follower has fallen behind the leader's compacted log, and
// it panics outright — "need non-empty snapshot" — if what comes back is
// empty. The error is the documented way to say "not yet", and raft responds
// by backing off and asking again once maybeSnapshot has produced one.
//
// This returned `&raftpb.Snapshot{}, nil` from M2-1 until 2026-08-29, on the
// reasoning that raft tests the result with IsEmptySnap. It does, in the
// paths that RECEIVE a snapshot; the path that SENDS one panics instead.
// Under the nemesis a follower that was killed or paused long enough
// routinely falls past the retained window, so the leader asks, gets an empty
// snapshot, and the whole node dies — taking its partition's quorum with it.
// That is what aborted a 30-minute exit-gate run at the final balance read:
// the read barrier on partition 1 could not be established because a voter
// had panicked, so no worker could write a balance snapshot and neither the
// bank invariant nor replica divergence was ever checked.
func (s *Storage) Snapshot() (*raftpb.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snap == nil || raft.IsEmptySnap(s.snap) {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	// Read from disk on each call: raft asks only to send one, and a
	// payload of up to the message cap is not worth holding meanwhile.
	// Under the read lock, so it is the snapshot s.snap describes.
	var snap raftpb.Snapshot
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(SnapshotKey(s.group))
		if err != nil {
			return err
		}
		return item.Value(func(b []byte) error { return proto.Unmarshal(b, &snap) })
	})
	if err != nil {
		return nil, fmt.Errorf("raftdb: group %d: read snapshot: %w", s.group, err)
	}
	return &snap, nil
}

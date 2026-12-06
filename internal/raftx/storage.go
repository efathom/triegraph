package raftx

import (
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Storage is the durable half of a Raft group: raft's own read interface
// plus the writes the Ready pump performs. *raftdb.Storage satisfies it.
//
// It is an interface rather than a concrete type so raftx does not depend on
// internal/raftdb. A group is a consensus mechanism; where its log lives is a
// separate decision, and tests want one that never touches a disk.
type Storage interface {
	raft.Storage

	// Save persists one Ready's log entries and hard state as ONE durable
	// write: entries discard any conflicting suffix (raft re-sends entries
	// a follower already has, and after a leader change sends entries that
	// CONFLICT with what is stored), and both must be durable before the
	// Ready's messages acknowledge them to a peer. Either may be empty.
	//
	// One write, not two, because a kill between them is unrecoverable on
	// a bootstrap: its entries without the hard state committing them read
	// as a fresh node, and raft refuses to bootstrap over a nonempty log.
	Save(hs *raftpb.HardState, entries []*raftpb.Entry) error

	// SetConfState persists membership as of the last applied conf change.
	SetConfState(cs *raftpb.ConfState) error

	// SetApplied records how far the state machine has progressed, so a
	// restart resumes instead of replaying the whole log.
	SetApplied(index uint64) error

	// Applied reports what SetApplied last recorded, or 0 if never.
	Applied() uint64

	// ApplySnapshot replaces the log with a snapshot.
	ApplySnapshot(snap *raftpb.Snapshot) error

	// CreateSnapshot records a snapshot the application generated at index i.
	CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error)

	// Compact discards every entry at or below index, keeping its term.
	Compact(index uint64) error
}

// memStorage adapts raft.MemoryStorage to Storage. The ConfState and applied
// index are kept in memory and lost on restart — which is the honest
// behaviour for a store that loses the log on restart too.
type memStorage struct {
	*raft.MemoryStorage

	mu      sync.Mutex
	cs      *raftpb.ConfState
	applied uint64
}

// NewMemStorage returns a volatile Storage. It is what a Group falls back to
// when GroupConfig.Storage is nil, so a test that does not care about
// durability configures nothing.
func NewMemStorage() Storage {
	return &memStorage{MemoryStorage: raft.NewMemoryStorage()}
}

func (m *memStorage) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if len(entries) > 0 {
		if err := m.Append(entries); err != nil {
			return err
		}
	}
	if hs != nil {
		return m.SetHardState(hs)
	}
	return nil
}

func (m *memStorage) SetConfState(cs *raftpb.ConfState) error {
	m.mu.Lock()
	m.cs = cs
	m.mu.Unlock()
	return nil
}

func (m *memStorage) SetApplied(index uint64) error {
	m.mu.Lock()
	m.applied = index
	m.mu.Unlock()
	return nil
}

func (m *memStorage) Applied() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applied
}

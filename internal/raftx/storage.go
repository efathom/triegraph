package raftx

import (
	"errors"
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

	// Save persists one Ready -- its snapshot, its log entries and its
	// hard state, any of which may be empty -- as ONE durable write, all of
	// it before the Ready's messages acknowledge any of it to a peer. A
	// snapshot replaces the log; entries discard any conflicting suffix
	// (raft re-sends entries a follower already has, and after a leader
	// change sends entries that CONFLICT with what is stored).
	//
	// One write, because a kill between two of them can be permanent:
	// a bootstrap's entries without the hard state committing them read as
	// a fresh node, which raft refuses to bootstrap over a nonempty log;
	// and a snapshot's truncation point beside the previous hard state,
	// whose Commit is below it, makes raft panic on every restart.
	Save(snap *raftpb.Snapshot, hs *raftpb.HardState, entries []*raftpb.Entry) error

	// ResetLog discards every entry of a log that no hard state covers,
	// and refuses any other. See StartGroup.
	ResetLog() error

	// SetConfState persists membership as of the last applied conf change,
	// and with it, in the same write, the group's ConfVer and the index it
	// was reached at.
	SetConfState(cs *raftpb.ConfState, confVer, at uint64) error

	// ConfVer reports what SetConfState last persisted, or 0 at 0.
	ConfVer() (confVer, at uint64)

	// SetConfVerProvisional durably marks the ConfVer as a provisional
	// count, or as exact again; ConfVerProvisional reports the mark. See
	// Group.ConfVerProvisional.
	SetConfVerProvisional(on bool) error
	ConfVerProvisional() bool

	// SetApplied records how far the state machine has progressed, so a
	// restart resumes instead of replaying the whole log.
	SetApplied(index uint64) error

	// Applied reports what SetApplied last recorded, or 0 if never.
	Applied() uint64

	// CreateSnapshot records a snapshot the application generated at index i.
	CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error)

	// Compact discards every entry at or below index, keeping its term.
	Compact(index uint64) error

	// SnapshotInfo is the newest recorded snapshot's index and payload
	// size, without reading the payload: (0, 0) when there is none.
	SnapshotInfo() (index uint64, size int)

	// SetSnapshotData rewrites the newest snapshot's payload, keeping its
	// metadata. It does nothing when there is no snapshot.
	SetSnapshotData(data []byte) error

	// PinLog stops truncation from discarding any entry above index;
	// NoPin lifts it.
	PinLog(index uint64)
}

// memStorage adapts raft.MemoryStorage to Storage. The ConfState and applied
// index are kept in memory and lost on restart — which is the honest
// behaviour for a store that loses the log on restart too.
type memStorage struct {
	*raft.MemoryStorage

	mu                 sync.Mutex
	cs                 *raftpb.ConfState
	confVer, confVerAt uint64
	provisional        bool
	applied            uint64
}

// NewMemStorage returns a volatile Storage. It is what a Group falls back to
// when GroupConfig.Storage is nil, so a test that does not care about
// durability configures nothing.
func NewMemStorage() Storage {
	return &memStorage{MemoryStorage: raft.NewMemoryStorage()}
}

func (m *memStorage) Save(snap *raftpb.Snapshot, hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if snap != nil && !raft.IsEmptySnap(snap) {
		if err := m.ApplySnapshot(snap); err != nil {
			return err
		}
	}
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

// ResetLog swaps in an empty log. It runs before raft is started on the
// storage, so nothing else holds the one it replaces.
func (m *memStorage) ResetLog() error {
	hs, _, err := m.InitialState()
	if err != nil {
		return err
	}
	if !raft.IsEmptyHardState(hs) {
		return errors.New("raftx: refusing to reset a log with a hard state")
	}
	m.MemoryStorage = raft.NewMemoryStorage()
	return nil
}

func (m *memStorage) SetConfState(cs *raftpb.ConfState, confVer, at uint64) error {
	m.mu.Lock()
	m.cs = cs
	m.confVer, m.confVerAt = confVer, at
	m.mu.Unlock()
	return nil
}

func (m *memStorage) ConfVer() (confVer, at uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.confVer, m.confVerAt
}

func (m *memStorage) SetConfVerProvisional(on bool) error {
	m.mu.Lock()
	m.provisional = on
	m.mu.Unlock()
	return nil
}

func (m *memStorage) ConfVerProvisional() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.provisional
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

func (m *memStorage) SnapshotInfo() (uint64, int) {
	snap, err := m.Snapshot()
	if err != nil {
		return 0, 0
	}
	return snap.GetMetadata().GetIndex(), len(snap.GetData())
}

// SetSnapshotData does nothing: a memStorage keeps its snapshot as raft
// gave it.
func (m *memStorage) SetSnapshotData([]byte) error { return nil }

// PinLog does nothing: nothing truncates a memStorage but its group.
func (m *memStorage) PinLog(uint64) {}

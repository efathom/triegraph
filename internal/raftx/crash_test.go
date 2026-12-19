package raftx

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftdb"
)

// crashingStorage models a process killed after its first `limit` durable
// writes: every write after that never reaches the disk. Each method call
// is one write, because each is one commit to the store underneath; a call
// that would cross the limit fails instead, which stops the group the way
// a SIGKILL would have stopped the process.
type crashingStorage struct {
	Storage
	mu      sync.Mutex
	limit   int
	writes  int
	crashed bool
}

func (c *crashingStorage) write(fn func() error) error {
	c.mu.Lock()
	if c.writes >= c.limit {
		c.crashed = true
		c.mu.Unlock()
		return errors.New("crashed")
	}
	c.writes++
	c.mu.Unlock()
	return fn()
}

func (c *crashingStorage) isCrashed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.crashed
}

func (c *crashingStorage) Save(snap *raftpb.Snapshot, hs *raftpb.HardState, e []*raftpb.Entry) error {
	return c.write(func() error { return c.Storage.Save(snap, hs, e) })
}

func (c *crashingStorage) ResetLog() error {
	return c.write(c.Storage.ResetLog)
}

func (c *crashingStorage) SetConfState(cs *raftpb.ConfState, confVer, at uint64) error {
	return c.write(func() error { return c.Storage.SetConfState(cs, confVer, at) })
}

func (c *crashingStorage) SetApplied(i uint64) error {
	return c.write(func() error { return c.Storage.SetApplied(i) })
}

func (c *crashingStorage) Compact(i uint64) error {
	return c.write(func() error { return c.Storage.Compact(i) })
}

func (c *crashingStorage) CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) (*raftpb.Snapshot, error) {
	var s *raftpb.Snapshot
	err := c.write(func() error {
		var err error
		s, err = c.Storage.CreateSnapshot(i, cs, data)
		return err
	})
	return s, err
}

var threePeers = []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}

// durableSM is a state machine whose applied index survives the "kill", as
// the cluster's kvdb does a SIGKILL: Install moves it to the snapshot's
// index, and a restart starts raft from it.
type durableSM struct {
	mu      sync.Mutex
	applied uint64
	// killOnInstall makes install fail with nothing installed: the kill
	// that lands after the snapshot is persisted and before it is
	// installed.
	killOnInstall bool
}

func (m *durableSM) apply(i uint64, _ []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i > m.applied {
		m.applied = i
	}
	return nil
}

func (m *durableSM) install(i uint64, _ []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.killOnInstall {
		return errors.New("killed before the install")
	}
	m.applied = i
	return nil
}

func (m *durableSM) index() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applied
}

// startOn starts node 1 of a three-voter group over st. The loop drains
// Ready on a tick, so the tick must be short for anything to be persisted.
func startOn(t *testing.T, st Storage, sm *durableSM) *Group {
	t.Helper()
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       threePeers,
		Storage:     st,
		Applied:     sm.index(),
		Apply:       sm.apply,
		Install:     sm.install,
		Transport:   &recordingTransport{},
		TickMS:      10,
	})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// restartAndRecover reopens dir and restarts node 1 over it, as a process
// restarted after a SIGKILL would: same Peers, nothing in memory. It fails
// the test unless the group starts -- without an error or a raft panic --
// and comes back with its three voters, its state machine at least as far
// as the log's truncation point.
func restartAndRecover(t *testing.T, dir string, sm *durableSM) {
	t.Helper()
	db, st := openGroupStorage(t, dir)
	t.Cleanup(func() { _ = db.Close() })
	var (
		g   *Group
		err error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		g, err = StartGroup(GroupConfig{
			PartitionID: 1,
			Self:        1,
			Peers:       threePeers,
			Storage:     st,
			Applied:     sm.index(),
			Apply:       sm.apply,
			Install:     sm.install,
			Transport:   &recordingTransport{},
			TickMS:      10,
		})
	}()
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer g.Stop()
	waitFor(t, "voters {1,2,3} after restart", func() bool {
		v := g.ConfState().GetVoters()
		return len(v) == 3 && v[0]+v[1]+v[2] == 6 && v[0]*v[1]*v[2] == 6
	})
	first, err := st.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	if got := sm.index(); got < first-1 {
		t.Fatalf("state machine at %d after restart, below the log's truncation point %d", got, first-1)
	}
}

// A node killed at ANY point while persisting its bootstrap must restart.
//
// Bootstrap's first Ready carries the membership entries and the hard state
// that commits them. Written as two commits, a kill between them leaves
// entries with no hard state: StartGroup then reads the directory as fresh
// (empty HardState, no voters), bootstraps again, and raft refuses -- "can't
// bootstrap a nonempty Storage" -- on every restart from then on. The chaos
// suite hit it in TestLosingQuorumIsSurvivable, which kills two nodes the
// moment they answer /livez, i.e. right on top of that first Ready.
func TestABootstrapInterruptedAtAnyWriteRestarts(t *testing.T) {
	// The bootstrap persists in a handful of writes (entries and hard
	// state, membership, applied index); 8 is past all of them, which the
	// last case asserts, so every interruption point is covered.
	const maxLimit = 8
	for limit := 0; limit <= maxLimit; limit++ {
		t.Run(fmt.Sprintf("crash after %d writes", limit), func(t *testing.T) {
			dir := t.TempDir()
			db, st := openGroupStorage(t, dir)
			cs := &crashingStorage{Storage: st, limit: limit}
			sm := &durableSM{}
			g := startOn(t, cs, sm)
			// Either the "kill" landed, or the whole bootstrap (three
			// membership entries, committed and applied) reached the disk.
			waitFor(t, "bootstrap persisted or crashed", func() bool {
				return cs.isCrashed() || st.Applied() >= uint64(len(threePeers))
			})
			g.Stop()
			if limit == maxLimit && cs.isCrashed() {
				t.Fatalf("the bootstrap needs more than %d writes; raise maxLimit", maxLimit)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			restartAndRecover(t, dir, sm)
		})
	}
}

// A follower killed at ANY point while persisting a snapshot it was sent
// must restart.
//
// A snapshot Ready carries the snapshot (truncation point N) and a hard
// state committing at least N. Written as two commits, a kill between them
// leaves truncation point N beside the old hard state, Commit < N, and raft
// panics in loadState -- "state.commit is out of range" -- on every restart.
// A follower caught up by snapshot is exactly what the chaos nemesis makes.
func TestASnapshotInterruptedAtAnyWriteRestarts(t *testing.T) {
	const maxLimit = 4
	for limit := 0; limit <= maxLimit; limit++ {
		t.Run(fmt.Sprintf("crash after %d writes", limit), func(t *testing.T) {
			dir := t.TempDir()
			db, st := openGroupStorage(t, dir)
			cs := &crashingStorage{Storage: st, limit: 1 << 30}
			sm := &durableSM{}
			g := startOn(t, cs, sm)
			waitFor(t, "bootstrap applied", func() bool { return st.Applied() >= 3 })

			cs.mu.Lock()
			cs.limit = cs.writes + limit
			cs.mu.Unlock()
			// Node 2, leader of a later term, catches node 1 up with a
			// snapshot well past its log.
			const snapIndex = 10
			if err := g.Step(&raftpb.Message{
				Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
				Term: proto.Uint64(100),
				Snapshot: &raftpb.Snapshot{
					Data: []byte("state"),
					Metadata: &raftpb.SnapshotMetadata{
						Index: proto.Uint64(snapIndex), Term: proto.Uint64(100),
						ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
					},
				},
			}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "snapshot persisted or crashed", func() bool {
				return cs.isCrashed() || g.AppliedIndex() >= snapIndex
			})
			g.Stop()
			if limit == maxLimit && cs.isCrashed() {
				t.Fatalf("the snapshot needs more than %d writes; raise maxLimit", maxLimit)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			restartAndRecover(t, dir, sm)
		})
	}
}

// legacyBootstrap is the directory the binary before the one-write Save
// left behind when killed between its two writes: the bootstrap's
// membership entries on disk, no hard state, no membership.
func legacyBootstrap(t *testing.T, dir string) {
	t.Helper()
	db, err := raftdb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	var es []*raftpb.Entry
	for i, p := range threePeers {
		cc := raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(p.ID)}
		b, err := proto.Marshal(&cc)
		if err != nil {
			t.Fatal(err)
		}
		es = append(es, &raftpb.Entry{
			Type: raftpb.EntryConfChange.Enum(), Term: proto.Uint64(1),
			Index: proto.Uint64(uint64(i + 1)), Data: b,
		})
	}
	if err := st.Append(es); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// A directory an older binary already left half-bootstrapped is repaired on
// restart, not refused forever.
func TestALegacyInterruptedBootstrapIsRepaired(t *testing.T) {
	dir := t.TempDir()
	legacyBootstrap(t, dir)
	restartAndRecover(t, dir, &durableSM{})
}

// snapMsg is node 2, leader of a later term, catching node 1 up with a
// snapshot at index well past its log.
func snapMsg(index uint64) *raftpb.Message {
	return &raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(100),
		Snapshot: &raftpb.Snapshot{
			Data: []byte("state"),
			Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(index), Term: proto.Uint64(100),
				ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
			},
		},
	}
}

// persistSnapshotThenKill leaves dir holding a persisted snapshot at
// snapIndex that the state machine never installed.
func persistSnapshotThenKill(t *testing.T, dir string, sm *durableSM, snapIndex uint64) {
	t.Helper()
	db, st := openGroupStorage(t, dir)
	g := startOn(t, st, sm)
	waitFor(t, "bootstrap applied", func() bool { return st.Applied() >= 3 })
	sm.mu.Lock()
	sm.killOnInstall = true
	sm.mu.Unlock()
	if err := g.Step(snapMsg(snapIndex)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the install was killed", func() bool { return g.Err() != nil })
	g.Stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if first, _ := func() (uint64, error) {
		db, st := openGroupStorage(t, dir)
		defer func() { _ = db.Close() }()
		return st.FirstIndex()
	}(); first != snapIndex+1 {
		t.Fatalf("the snapshot was not persisted before the install: first index %d", first)
	}
	if got := sm.index(); got >= snapIndex {
		t.Fatalf("the killed install still moved the state machine to %d", got)
	}
}

// A kill between persisting a snapshot and installing it: the restart
// installs the snapshot from disk, since raft can neither replay what was
// truncated nor start with the state machine below its first index.
func TestASnapshotPersistedButNotInstalledIsInstalledOnRestart(t *testing.T) {
	const snapIndex = 10
	dir := t.TempDir()
	sm := &durableSM{}
	persistSnapshotThenKill(t, dir, sm, snapIndex)
	sm.mu.Lock()
	sm.killOnInstall = false
	sm.mu.Unlock()
	restartAndRecover(t, dir, sm)
	if got := sm.index(); got != snapIndex {
		t.Fatalf("state machine at %d after restart, want the snapshot's %d", got, snapIndex)
	}
}

// When that re-install fails, the group starts STOPPED, with the reason --
// it does not fail StartGroup, which would keep every other partition of
// the node down with it.
func TestAFailedReinstallStartsTheGroupStopped(t *testing.T) {
	dir := t.TempDir()
	sm := &durableSM{}
	persistSnapshotThenKill(t, dir, sm, 10)

	db, st := openGroupStorage(t, dir)
	t.Cleanup(func() { _ = db.Close() })
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       threePeers,
		Storage:     st,
		Applied:     sm.index(),
		Apply:       sm.apply,
		Install:     sm.install,
		Transport:   &recordingTransport{},
		TickMS:      10,
	})
	if err != nil {
		t.Fatalf("StartGroup failed (the whole node would not open): %v", err)
	}
	defer g.Stop()
	if g.Err() == nil {
		t.Fatal("the group started running over a state machine below its log")
	}
	if err := g.Propose([]byte("x")); err == nil || errors.Is(err, ErrStopped) {
		t.Fatalf("Propose on the stopped group = %v, want the install failure", err)
	}
}

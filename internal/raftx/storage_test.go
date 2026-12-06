package raftx

import (
	"errors"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/raftdb"
)

// openGroupStorage returns a durable Storage for group 1 under dir, plus the
// DB so the caller can close and reopen it.
func openGroupStorage(t *testing.T, dir string) (*raftdb.DB, Storage) {
	t.Helper()
	db, err := raftdb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := db.Storage(1)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return db, st
}

// failingStorage wraps a Storage and can be told to start failing appends
// (Save with entries), the one write raft cannot proceed without.
type failingStorage struct {
	Storage
	mu   sync.Mutex
	fail bool
}

func (f *failingStorage) failAppends() {
	f.mu.Lock()
	f.fail = true
	f.mu.Unlock()
}

func (f *failingStorage) Save(snap *raftpb.Snapshot, hs *raftpb.HardState, e []*raftpb.Entry) error {
	f.mu.Lock()
	fail := f.fail
	f.mu.Unlock()
	if fail && len(e) > 0 {
		return errors.New("disk is on fire")
	}
	return f.Storage.Save(snap, hs, e)
}

// A group over durable storage must come back with its log, its membership
// and its applied index — and must NOT re-apply entries the state machine
// has already seen.
func TestGroupRecoversFromDurableStorage(t *testing.T) {
	dir := t.TempDir()

	db, st := openGroupStorage(t, dir)
	first := &applyLog{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       []raft.Peer{{ID: 1}},
		Storage:     st,
		Apply:       first.apply,
		Transport:   &recordingTransport{},
		TickMS:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	for _, s := range []string{"a", "b", "c"} {
		if err := g.Propose([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "three entries applied", func() bool { return first.count() == 3 })
	g.Stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart over the same directory. Peers is empty: membership comes from
	// the persisted ConfState, not from a second bootstrap.
	db2, st2 := openGroupStorage(t, dir)
	t.Cleanup(func() { _ = db2.Close() })
	second := &applyLog{}
	g2, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Storage:     st2,
		Apply:       second.apply,
		Transport:   &recordingTransport{},
		TickMS:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g2.Stop)

	if voters := g2.ConfState().GetVoters(); len(voters) != 1 || voters[0] != 1 {
		t.Errorf("ConfState after restart = %v, want [1] — membership was not persisted", voters)
	}

	// Nothing may be replayed: the applied index was persisted, so raft must
	// not hand those three entries back.
	time.Sleep(50 * time.Millisecond)
	if n := second.count(); n != 0 {
		t.Errorf("%d entries were re-applied after restart, want 0", n)
	}

	// And the recovered group is still usable.
	if err := g2.Campaign(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader re-elected", func() bool { return g2.LeaderID() == 1 })
	if err := g2.Propose([]byte("d")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "new entry applied", func() bool { return second.count() == 1 })
}

// A storage failure must stop the group and be reportable. Continuing after a
// failed append is how a node acknowledges an entry it does not have.
func TestStorageFailureStopsTheGroup(t *testing.T) {
	fs := &failingStorage{Storage: NewMemStorage()}
	log := &applyLog{}
	// Ticking is effectively off so the node cannot elect itself before the
	// fault is armed — otherwise the election's append races failAppends and
	// the test passes or fails on timing.
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       []raft.Peer{{ID: 1}},
		Storage:     fs,
		Apply:       log.apply,
		Transport:   &recordingTransport{},
		TickMS:      3_600_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()

	fs.failAppends()
	// Winning an election appends an empty entry, which now fails.
	_ = g.Campaign()

	waitFor(t, "group reports the storage failure", func() bool { return g.Err() != nil })
	if err := g.Propose([]byte("x")); err == nil {
		t.Error("Propose succeeded after a storage failure")
	} else if err == ErrStopped {
		t.Error("Propose returned ErrStopped; it must report the underlying failure")
	}
}

// The default remains volatile, so every existing single-node test keeps
// working without configuring storage at all.
func TestNilStorageDefaultsToMemory(t *testing.T) {
	g := startSingleNode(t, (&applyLog{}).apply, &recordingTransport{})
	if g.st == nil {
		t.Fatal("StartGroup left Storage nil")
	}
	if _, ok := g.st.(*memStorage); !ok {
		t.Errorf("default storage is %T, want *memStorage", g.st)
	}
}

// A restart that hands StartGroup a LOWER applied index than the Raft store
// recorded must report the lower one, and must not report the entries it is
// about to replay as applied until they have actually been applied.
//
// This is the crash the kvdb/raftdb split makes routine. The data store runs
// with SyncWrites off — the Raft log is its durability — so a SIGKILL can
// lose data writes whose applied index raftdb has already fsynced. That is
// why GroupConfig.Applied exists and why internal/cluster reads its own
// applied index back out of kvdb: raftdb's copy is an upper bound, not the
// recovery authority.
//
// AppliedIndex is not a report for humans. cluster.Node.ReadBarrier polls it
// to decide when a linearizable read may proceed, so a group that answers
// with raftdb's inflated number lets a read through against a data store that
// is still missing the entries being replayed — a snapshot that silently
// omits commits made before it, which is the lost update a bank workload
// records as vanished value.
func TestAppliedIndexDoesNotOutrunAReplayAfterCrashRecovery(t *testing.T) {
	dir := t.TempDir()

	db, st := openGroupStorage(t, dir)
	first := &applyLog{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Peers:       []raft.Peer{{ID: 1}},
		Storage:     st,
		Apply:       first.apply,
		Transport:   &recordingTransport{},
		TickMS:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	for _, s := range []string{"a", "b", "c"} {
		if err := g.Propose([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "three entries applied", func() bool { return first.count() == 3 })
	g.Stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, st2 := openGroupStorage(t, dir)
	t.Cleanup(func() { _ = db2.Close() })

	// What raftdb fsynced, and what the data store actually holds. The gap
	// is the writes the crash took with it.
	recorded := st2.Applied()
	if recorded < 2 {
		t.Fatalf("persisted applied index is %d, too small to model a crash", recorded)
	}
	const lost = 2
	honest := recorded - lost

	// Apply blocks, so the replay cannot finish while the assertion runs.
	// Without this the loop would repair the index microseconds later and
	// the window this test is about would close before it could be observed.
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	replayed := &applyLog{}
	g2, err := StartGroup(GroupConfig{
		PartitionID: 1,
		Self:        1,
		Storage:     st2,
		// What the state machine actually holds, which is the recovery
		// authority GroupConfig.Applied documents.
		Applied: honest,
		Apply: func(i uint64, b []byte) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			return replayed.apply(i, b)
		},
		Transport: &recordingTransport{},
		TickMS:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(release); g2.Stop() })

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the replay never reached Apply, so nothing was verified")
	}

	if got := g2.AppliedIndex(); got > honest {
		t.Errorf("AppliedIndex() = %d while entries above %d are still replaying "+
			"(raftdb recorded %d before the crash) — a read barrier polling this "+
			"would admit a read against data that is missing those entries",
			got, honest, recorded)
	}
}

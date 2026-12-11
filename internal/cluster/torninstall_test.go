package cluster

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
)

// A snapshot's rows do not fit one Badger commit, so a kill can land
// between any two of them. The dump carries the sender's applied state as
// one row among the rest, so a torn install could read as a complete one.

var errKilled = errors.New("killed during the install")

// killInstalls makes every snapshot install land only the rows keep picks,
// then fail, as a kill part way through one does; the returned func undoes
// it.
func killInstalls(t *testing.T, keep func(kv.Op) bool) (revive func()) {
	t.Helper()
	real := installRows
	revive = func() { installRows = real }
	t.Cleanup(revive)
	installRows = func(s *kv.Store, ops []kv.Op) error {
		var some []kv.Op
		for _, op := range ops {
			if keep(op) {
				some = append(some, op)
			}
		}
		if err := real(s, some); err != nil {
			return err
		}
		return errKilled
	}
	return revive
}

func isStub(op kv.Op) bool { return kv.Tag(op.Key[kv.PIDLen]) == kv.TagVertexStub }

// persistSnapshot puts a received snapshot in a raft directory, as raftx
// does before installing it.
func persistSnapshot(t *testing.T, dir string, group, index uint64, data []byte) {
	t.Helper()
	db, err := raftdb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := db.Storage(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Save(
		&raftpb.Snapshot{Data: data, Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(index), Term: proto.Uint64(2), ConfState: &raftpb.ConfState{Voters: []uint64{1}}}},
		&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(index)}, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestATornSnapshotInstallIsRedoneAtTheNextStart(t *testing.T) {
	src := openManagedNode(t)
	seedVertices(t, src, 1, 1, 2, 3, 4, 5, 6)
	idx, data, err := src.GenerateSnapshot(1)
	if err != nil {
		t.Fatal(err)
	}
	want := dumpPartition(t, src, 1)

	cfg := Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		RaftDir: t.TempDir(), DataDir: t.TempDir(), TickMS: 5, ManagedStore: StoreMode(true),
		Partitions: map[uint32]Partition{1: {Voters: []uint64{1}}},
	}
	persistSnapshot(t, cfg.RaftDir, 1, idx, data)
	// Everything lands but the vertices: the bookkeeping rows with it.
	revive := killInstalls(t, func(op kv.Op) bool { return !isStub(op) })
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := n.appliedIndex(1); got != 0 {
		t.Errorf("a torn install reads as applied through %d", got)
	}
	_ = n.Close()
	revive()

	n, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if got := n.appliedIndex(1); got != idx {
		t.Errorf("applied index after the next start = %d, want %d", got, idx)
	}
	got := dumpPartition(t, n, 1)
	for k, v := range want {
		if !bytes.Equal(got[k], v) {
			t.Errorf("key %x is missing or different after the next start", k)
		}
	}
}

// A partition born of a split is hosted because its range record says so,
// and that is one of the rows an install can be killed before.
func TestATornInstallDoesNotLoseASplitsChild(t *testing.T) {
	raftDir, dataDir := t.TempDir(), t.TempDir()
	n := openManagedNodeAt(t, raftDir, dataDir)
	seedVertices(t, n, 1, 10, 60)
	if err := n.Split(directCtx(t), 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	idx, data, err := n.GenerateSnapshot(2)
	if err != nil {
		t.Fatal(err)
	}
	if idx == 0 {
		// The child has applied nothing of its own yet; a write gives its
		// snapshot an index.
		waitFor(t, "the child to lead", func() bool { return n.LeaderID(2) != 0 })
		f := counterFrom(max(rawNewestTS(t, n, 1), rawNewestTS(t, n, 2)))
		n.tsFn.Store(&f)
		seedVertices(t, n, 2, 70)
		if idx, data, err = n.GenerateSnapshot(2); err != nil || idx == 0 {
			t.Fatalf("GenerateSnapshot = %d, %v", idx, err)
		}
	}
	revive := killInstalls(t, isStub)
	if err := n.InstallSnapshot(2, idx, data); !errors.Is(err, errKilled) {
		t.Fatalf("InstallSnapshot = %v, want the kill", err)
	}
	_ = n.Close()
	revive()

	n = openManagedNodeAt(t, raftDir, dataDir)
	if got := n.Partitions(); !slices.Equal(got, []uint32{1, 2}) {
		t.Errorf("hosted partitions after the next start = %v, want [1 2]", got)
	}
}

// The lock index is derived from the rows, so an install that brings locks
// brings what they hold back.
func TestAnInstalledSnapshotBringsItsLocks(t *testing.T) {
	src := openManagedNode(t)
	seedVertices(t, src, 1, 10)
	r := &TxnRouter{Node: src}
	k := kv.VertexStubKey(1, 10)
	start := mint(t, src, 1)
	if err := r.DirectPrewrite(directCtx(t), 1, putMut(k, "v"), nil, nil, nil, nil, k, start, 60_000); err != nil {
		t.Fatal(err)
	}
	seedVertices(t, src, 1, 11) // L moves past the lock
	idx, data, err := src.GenerateSnapshot(1)
	if err != nil {
		t.Fatal(err)
	}

	dst := openManagedNode(t)
	if err := dst.InstallSnapshot(1, idx, data); err != nil {
		t.Fatal(err)
	}
	held := dst.HeldLocks(1)
	if len(held) != 1 || !bytes.Equal(held[0].Key, k) || held[0].Lock.StartTS != start {
		t.Errorf("held locks after the install = %+v, want the one on %x from %d", held, k, start)
	}
	if l, err := dst.ClosedTS(1); err != nil || l != start-1 {
		t.Errorf("ClosedTS after the install = %d, %v; want %d, below the lock", l, err, start-1)
	}
}

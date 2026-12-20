package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftdb"
)

// A data directory belongs to the store that created it. Opened under
// another id, its raft state and rows would speak for a store they never
// belonged to.
func TestANodeRefusesAnotherStoresDataDirectory(t *testing.T) {
	cfg := bootedConfig(t)
	cfg.NodeID = 2
	cfg.Peers = map[uint64]string{2: cfg.Addr}
	cfg.Partitions = map[uint32]Partition{1: {Voters: []uint64{2}}}
	cfg.RaftDir = t.TempDir()
	n, err := Open(cfg)
	if err == nil {
		_ = n.Close()
		t.Fatal("node 2 opened node 1's data directory")
	}
	if want := "cluster: data directory belongs to store 1, config says 2"; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %v, want %q", err, want)
	}
}

// The incarnation is written once, with the data directory, and every
// heartbeat carries it: a restart keeps it, which is how PD tells a
// restarted store from a wiped one.
func TestANodeKeepsItsIncarnation(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmanaged", true: "managed"}[managed], func(t *testing.T) {
			cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
			cfg.ManagedStore = StoreMode(managed)
			n := openFor(t, cfg)
			first := n.heartbeatRequest().GetStore().GetIncarnation()
			if first == 0 {
				t.Fatal("the heartbeat carries no incarnation")
			}
			if err := n.Close(); err != nil {
				t.Fatal(err)
			}
			if again := openFor(t, cfg).heartbeatRequest().GetStore().GetIncarnation(); again != first {
				t.Errorf("incarnation after a restart = %#x, want %#x", again, first)
			}
			wiped := cfg
			wiped.DataDir, wiped.RaftDir = t.TempDir(), t.TempDir()
			if other := openFor(t, wiped).heartbeatRequest().GetStore().GetIncarnation(); other == first || other == 0 {
				t.Errorf("a new data directory has incarnation %#x, the old one had %#x", other, first)
			}
		})
	}
}

// identityIn reads a closed node's raft-store identity: (id, incarnation),
// or ok false when there is none.
func identityIn(t *testing.T, raftDir string) (id, inc uint64, ok bool) {
	t.Helper()
	db, err := raftdb.Open(raftDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	v, ok, err := db.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return 0, 0, false
	}
	return binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), true
}

// setRaftIdentity writes a raft-store identity into a closed raftDir, or
// removes it when inc is 0.
func setRaftIdentity(t *testing.T, raftDir string, id, inc uint64) {
	t.Helper()
	if inc == 0 {
		db, err := badger.Open(badger.DefaultOptions(raftDir).WithLogger(nil))
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Update(func(txn *badger.Txn) error { return txn.Delete(raftdb.IdentityKey()) }); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return
	}
	db, err := raftdb.Open(raftDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetIdentity(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, id), inc)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// openRefused opens cfg, which must fail with want.
func openRefused(t *testing.T, cfg Config, want string) {
	t.Helper()
	n, err := Open(cfg)
	if err == nil {
		_ = n.Close()
		t.Fatalf("opened; want %q", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Errorf("err = %v, want %q", err, want)
	}
}

// The identity is in both stores, and a node whose two stores do not tell
// the same story about it does not open: either store lost alone is an
// empty directory under an id that held state.
func TestTheIdentityIsKeptInBothStores(t *testing.T) {
	t.Run("a first open writes both", func(t *testing.T) {
		cfg := bootedConfig(t)
		id, inc, ok := identityIn(t, cfg.RaftDir)
		if !ok || id != 1 {
			t.Fatalf("raft store identity = store %d (present %v), want store 1", id, ok)
		}
		if got := openFor(t, cfg).heartbeatRequest().GetStore().GetIncarnation(); got != inc {
			t.Errorf("incarnation %#x, the raft store has %#x", got, inc)
		}
	})
	t.Run("one with raft state and only a data store identity is finished", func(t *testing.T) {
		cfg := bootedConfig(t)
		_, inc, _ := identityIn(t, cfg.RaftDir)
		setRaftIdentity(t, cfg.RaftDir, 0, 0)
		n := openFor(t, cfg)
		if got := n.heartbeatRequest().GetStore().GetIncarnation(); got != inc {
			t.Errorf("incarnation %#x, want the data store's %#x", got, inc)
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if _, got, ok := identityIn(t, cfg.RaftDir); !ok || got != inc {
			t.Errorf("raft store identity after the open = %#x (present %v), want %#x", got, ok, inc)
		}
	})
	t.Run("a lost raft directory is refused", func(t *testing.T) {
		cfg := bootedConfig(t)
		cfg.RaftDir = t.TempDir()
		openRefused(t, cfg, "cluster: raft directory was re-created under store 1; give this node a new id")
	})
	t.Run("a lost data directory is refused", func(t *testing.T) {
		cfg := bootedConfig(t)
		cfg.DataDir = t.TempDir()
		openRefused(t, cfg, "cluster: data directory was re-created under store 1; give this node a new id")
	})
	t.Run("a first open cut short after the raft store's write is finished", func(t *testing.T) {
		cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
		setRaftIdentity(t, cfg.RaftDir, 1, 0x77)
		if got := openFor(t, cfg).heartbeatRequest().GetStore().GetIncarnation(); got != 0x77 {
			t.Errorf("incarnation %#x, want the raft store's 0x77", got)
		}
	})
	t.Run("two stores of different incarnations are refused", func(t *testing.T) {
		a, b := bootedConfig(t), bootedConfig(t)
		_, incA, _ := identityIn(t, a.RaftDir)
		_, incB, _ := identityIn(t, b.RaftDir)
		a.RaftDir = b.RaftDir
		openRefused(t, a, fmt.Sprintf(
			"cluster: data directory and raft directory hold different identities (store 1 incarnation %#x, store 1 incarnation %#x)",
			incA, incB))
	})
}

// A node reopened under its old id with both directories wiped opens --
// there is nothing local to contradict it -- but PD holds the id's old
// incarnation: linking fails with the refusal, and the node stops every
// group rather than vote under an id whose votes it has lost.
func TestARecreatedNodeIsRefusedByPDAndStops(t *testing.T) {
	c := startTestPD(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	n := openFor(t, cfg)
	if err := n.StartPDLink(ctx, c, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	inc := n.heartbeatRequest().GetStore().GetIncarnation()
	waitFor(t, "PD to record the incarnation", func() bool {
		d, err := c.RefreshDirectory(ctx)
		return err == nil && d.Stores[1] != nil && d.Stores[1].Incarnation == inc
	})
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.DataDir, cfg.RaftDir = t.TempDir(), t.TempDir()
	again := openFor(t, cfg)
	err := again.StartPDLink(ctx, c, 20*time.Millisecond)
	if !errors.Is(err, pd.ErrStoreRefused) {
		t.Fatalf("StartPDLink of a re-created store = %v, want pd.ErrStoreRefused", err)
	}
	select {
	case <-again.PDRefused():
	default:
		t.Error("PDRefused is not closed after the refusal")
	}
	if !errors.Is(again.PDRefusal(), pd.ErrStoreRefused) {
		t.Errorf("PDRefusal = %v", again.PDRefusal())
	}
	waitFor(t, "every group to stop", func() bool { return len(again.Partitions()) == 0 })
}

// A refusal in the heartbeat loop stops the node's groups too, from the
// loop's own goroutine, and Close after it neither hangs nor fails.
func TestARefusalStopsTheNodeAndCloseStillReturns(t *testing.T) {
	n := singleNode(t)
	n.refuse(fmt.Errorf("%w: test", pd.ErrStoreRefused))
	select {
	case <-n.PDRefused():
	case <-time.After(10 * time.Second):
		t.Fatal("PDRefused did not close after a refusal")
	}
	waitFor(t, "every group to stop", func() bool { return len(n.Partitions()) == 0 })
	// Nor does one start after it: a split applying meanwhile, say.
	if err := n.startGroup(2, Partition{Voters: []uint64{1}}); !errors.Is(err, ErrRefused) {
		t.Errorf("a group started after the refusal: %v", err)
	}
	if got := n.Partitions(); len(got) != 0 {
		t.Errorf("partitions after the refusal = %v", got)
	}
	done := make(chan error, 1)
	go func() { done <- n.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung after a refusal")
	}
}

// cutShort is cfg with a first write of the store identity stopped after
// its first store's write, as a crash there would.
func cutShort(cfg Config) Config {
	cfg.IdentityWriteHook = func() error { return errors.New("cluster: cut short for the test") }
	return cfg
}

// forgetDataIdentity removes the identity from a closed node's
// (unmanaged) data store, as a data store written before identities has
// none.
func forgetDataIdentity(t *testing.T, dir string) {
	t.Helper()
	s, err := kv.Open(kv.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error { return x.Delete(kv.StoreIdentityKey()) }); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// An identity's first write is two writes, one per store, and a crash
// between them must leave a node that opens: whichever store is written
// first is the one whose lone record the next open finishes from.
func TestAnIdentityWriteCutShortIsFinished(t *testing.T) {
	t.Run("on a new node", func(t *testing.T) {
		cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
		if n, err := Open(cutShort(cfg)); err == nil {
			_ = n.Close()
			t.Fatal("the cut-short open succeeded")
		}
		n := openFor(t, cfg)
		inc := n.heartbeatRequest().GetStore().GetIncarnation()
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if _, got, ok := identityIn(t, cfg.RaftDir); !ok || got != inc {
			t.Errorf("raft store identity %#x (present %v), want %#x", got, ok, inc)
		}
	})
	t.Run("on an upgrade from a release with no identity", func(t *testing.T) {
		cfg := bootedConfig(t)
		setRaftIdentity(t, cfg.RaftDir, 0, 0)
		forgetDataIdentity(t, cfg.DataDir)
		if n, err := Open(cutShort(cfg)); err == nil {
			_ = n.Close()
			t.Fatal("the cut-short open succeeded")
		}
		n := openFor(t, cfg)
		waitFor(t, "the upgraded node to lead", func() bool { return n.LeaderID(1) == 1 })
	})
	t.Run("a raft store holding only an identity, over a data store with data, is refused", func(t *testing.T) {
		cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
		s, err := kv.Open(kv.Options{Dir: cfg.DataDir})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Update(func(x *kv.Txn) error { return x.Set(kv.PartitionRangeKey(1), []byte("rows")) }); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		setRaftIdentity(t, cfg.RaftDir, 1, 0x77)
		openRefused(t, cfg, "cluster: data directory does not belong to the raft directory's store 1")
	})
}

// Every heartbeat carries the space of the disk copies land on: PD moves
// no replica onto a store without room for it.
func TestAHeartbeatReportsDiskSpace(t *testing.T) {
	n := openFor(t, recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}}))
	st := n.heartbeatRequest().GetStore()
	if st.GetCapacity() == 0 || st.GetAvailable() == 0 || st.GetAvailable() > st.GetCapacity() {
		t.Errorf("heartbeat capacity %d, available %d", st.GetCapacity(), st.GetAvailable())
	}
}

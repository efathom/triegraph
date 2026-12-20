package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
)

// modeConfig is a one-node config over dataDir hosting parts partitions,
// its store mode left to the default unless the caller sets one. Its raft
// directory is dataDir's sibling, the same each time: a reopen with a new
// one is a lost raft directory, which the node refuses.
func modeConfig(t *testing.T, dataDir string, parts int) Config {
	t.Helper()
	ps := map[uint32]Partition{}
	for p := 1; p <= parts; p++ {
		ps[uint32(p)] = Partition{Voters: []uint64{1}}
	}
	return Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		Partitions: ps, RaftDir: dataDir + ".raft", DataDir: dataDir, TickMS: 5,
	}
}

// openMode opens cfg and reports whether its store came up managed.
func openMode(t *testing.T, cfg Config) bool {
	t.Helper()
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	managed := n.Store().Managed()
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	return managed
}

func marker(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, kv.ModeFile))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func TestANewDirectoryWithPDIsManaged(t *testing.T) {
	t.Run("PD configured", func(t *testing.T) {
		dir := t.TempDir()
		cfg := modeConfig(t, dir, 2)
		cfg.PD = map[uint64]string{1: "127.0.0.1:1"}
		if !openMode(t, cfg) {
			t.Fatal("a new directory with PD configured opened unmanaged")
		}
		if got := marker(t, dir); got != "managed" {
			t.Fatalf("%s = %q, want managed", kv.ModeFile, got)
		}
		// Reopened, the marker decides: still managed.
		if !openMode(t, modeConfig(t, dir, 2)) {
			t.Fatal("a managed directory reopened unmanaged")
		}
	})
	t.Run("PD linked by the caller", func(t *testing.T) {
		cfg := modeConfig(t, t.TempDir(), 2)
		cfg.LinksPD = true
		if !openMode(t, cfg) {
			t.Fatal("a new directory whose node links PD opened unmanaged")
		}
	})
	t.Run("exactly one partition", func(t *testing.T) {
		if !openMode(t, modeConfig(t, t.TempDir(), 1)) {
			t.Fatal("a new one-partition directory opened unmanaged")
		}
	})
	t.Run("no timestamp source", func(t *testing.T) {
		dir := t.TempDir()
		if openMode(t, modeConfig(t, dir, 2)) {
			t.Fatal("a new multi-partition directory without PD opened managed")
		}
		if got := marker(t, dir); got != "unmanaged" {
			t.Fatalf("%s = %q, want unmanaged", kv.ModeFile, got)
		}
	})
	t.Run("a directory that does not exist yet", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fresh")
		if !openMode(t, modeConfig(t, dir, 1)) {
			t.Fatal("a directory created by Open opened unmanaged")
		}
		if got := marker(t, dir); got != "managed" {
			t.Fatalf("%s = %q, want managed", kv.ModeFile, got)
		}
	})
}

func TestAnExistingUnmanagedDirectoryStaysUnmanaged(t *testing.T) {
	t.Run("marked unmanaged", func(t *testing.T) {
		dir := t.TempDir()
		cfg := modeConfig(t, dir, 1)
		cfg.ManagedStore = StoreMode(false)
		if openMode(t, cfg) {
			t.Fatal("an explicit unmanaged directory opened managed")
		}
		// One partition and PD: both would make a NEW directory managed.
		re := modeConfig(t, dir, 1)
		re.PD = map[uint64]string{1: "127.0.0.1:1"}
		if openMode(t, re) {
			t.Fatal("an unmanaged directory reopened managed")
		}
	})
	t.Run("data and no marker", func(t *testing.T) {
		dir := t.TempDir()
		s, err := kv.Open(kv.Options{Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Update(func(x *kv.Txn) error { return x.Set([]byte("k"), []byte("v")) }); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if openMode(t, modeConfig(t, dir, 1)) {
			t.Fatal("a directory holding data without a marker opened managed")
		}
	})
}

func TestAContradictingExplicitModeIsRefused(t *testing.T) {
	for _, created := range []bool{true, false} {
		name := map[bool]string{true: "managed", false: "unmanaged"}
		t.Run("created "+name[created], func(t *testing.T) {
			dir := t.TempDir()
			cfg := modeConfig(t, dir, 1)
			cfg.ManagedStore = StoreMode(created)
			if got := openMode(t, cfg); got != created {
				t.Fatalf("opened managed=%v, want %v", got, created)
			}
			re := modeConfig(t, dir, 1)
			re.ManagedStore = StoreMode(!created)
			n, err := Open(re)
			if err == nil {
				_ = n.Close()
				t.Fatalf("a %s directory opened as %s", name[created], name[!created])
			}
			msg := err.Error()
			for _, want := range []string{name[created], name[!created], kv.ModeFile} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q does not name %q", msg, want)
				}
			}
			// The agreeing setting still opens it.
			same := modeConfig(t, dir, 1)
			same.ManagedStore = StoreMode(created)
			if got := openMode(t, same); got != created {
				t.Fatalf("reopened managed=%v, want %v", got, created)
			}
		})
	}
}

func TestCypherWritesOnUnmanagedAreRefusedByName(t *testing.T) {
	un := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(false) })
	err := un.WritesSupported()
	if !errors.Is(err, exec.ErrWritesUnsupported) {
		t.Fatalf("WritesSupported on an unmanaged store = %v, want ErrWritesUnsupported", err)
	}
	if !strings.Contains(err.Error(), "managed_store") {
		t.Fatalf("error %q does not name managed_store", err)
	}
	m := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(true) })
	if err := m.WritesSupported(); err != nil {
		t.Fatalf("WritesSupported on a managed store = %v", err)
	}
}

// legacyDir is a data directory as a store created before the mode marker
// left it: unmanaged data, no marker.
func legacyDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	s, err := kv.Open(kv.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error { return x.Set([]byte("k"), []byte("v")) }); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A cluster whose stores predate the marker is unmanaged. A replacement
// replica on an empty directory must not come up managed beside them: it
// cannot tell joining them from bootstrapping, so with no explicit setting
// it refuses to start, naming managed_store; set to the peers' mode it
// opens in it.
func TestAnEmptyDirectoryJoiningAnUnmarkedUnmanagedPeerSetNeverRunsManaged(t *testing.T) {
	peers := map[uint64]string{1: "127.0.0.1:1", 2: "127.0.0.1:2", 3: "127.0.0.1:3"}
	member := func(id uint64, dir string) Config {
		return Config{
			NodeID: id, Addr: "127.0.0.1:0", Peers: peers,
			Partitions: map[uint32]Partition{1: {Voters: []uint64{1, 2, 3}}},
			RaftDir:    t.TempDir(), DataDir: dir, TickMS: 5,
			PD: map[uint64]string{1: "127.0.0.1:9"}, // a timestamp source: managed, were it alone
		}
	}
	for _, id := range []uint64{1, 2} {
		if openMode(t, member(id, legacyDir(t))) {
			t.Fatalf("existing member %d reopened managed", id)
		}
	}

	fresh := t.TempDir()
	cfg := member(3, fresh)
	n, err := Open(cfg)
	if err == nil {
		managed := n.Store().Managed()
		_ = n.Close()
		t.Fatalf("an empty directory joining peers opened (managed=%v), want a refusal", managed)
	}
	if !errors.Is(err, kv.ErrNoMode) || !strings.Contains(err.Error(), "managed_store") {
		t.Fatalf("refusal = %v, want kv.ErrNoMode naming managed_store", err)
	}
	if _, err := os.Stat(filepath.Join(fresh, kv.ModeFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused directory was marked: %v", err)
	}

	cfg.LinksPD, cfg.PD = true, nil
	cfg.ManagedStore = StoreMode(false)
	if openMode(t, cfg) {
		t.Fatal("an explicit unmanaged replacement opened managed")
	}
	if got := marker(t, fresh); got != "unmanaged" {
		t.Fatalf("%s = %q, want unmanaged", kv.ModeFile, got)
	}
}

// Where the two modes meet anyway -- a command or a snapshot from a
// replica in the other mode -- the apply fails outright (stopping the
// group), never a rejection the proposer does not share and never a
// silent landing.
func TestAModeMismatchFailsTheApplyLoudly(t *testing.T) {
	managed := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(true) })
	unmanaged := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(false) })
	row := []byte("\x00\x00\x00\x01row")

	check := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrModeMismatch) {
			t.Fatalf("%s = %v, want ErrModeMismatch", what, err)
		}
		if raftx.IsRejection(err) {
			t.Fatalf("%s is a rejection; a mismatch must fail the apply", what)
		}
		if !strings.Contains(err.Error(), "managed_store") {
			t.Fatalf("%s = %v, does not name managed_store", what, err)
		}
	}
	check("a managed replica applying an unstamped command", managed.requireFresh(1, 0))
	check("a managed replica landing an unstamped batch",
		managed.applyOps(1, 0, []kv.Op{{Key: row, Val: []byte("v")}}))
	check("an unmanaged replica applying a stamped command", unmanaged.requireFresh(1, 42))
	check("an unmanaged replica landing a stamped batch",
		unmanaged.applyOps(1, 42, []kv.Op{{Key: row, Val: []byte("v")}}))

	plain, err := encodeSnapshotBatch(1, []kv.Op{{Key: row, Val: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	check("a managed replica installing an unversioned snapshot", managed.InstallSnapshot(1, 10, plain))
	versioned, err := encodeSnapshotBatch(1, []kv.Op{{Key: row, Val: []byte("v"), Version: 7}})
	if err != nil {
		t.Fatal(err)
	}
	check("an unmanaged replica installing a versioned snapshot", unmanaged.InstallSnapshot(1, 10, versioned))

	// And neither landed anything.
	for name, n := range map[string]*Node{"managed": managed, "unmanaged": unmanaged} {
		if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
			if _, err := x.Get(row); !errors.Is(err, kv.ErrNotFound) {
				t.Errorf("%s replica holds the mismatched row: %v", name, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

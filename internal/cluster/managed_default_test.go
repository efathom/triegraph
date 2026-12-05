package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// modeConfig is a one-node config over dataDir hosting parts partitions,
// its store mode left to the default unless the caller sets one.
func modeConfig(t *testing.T, dataDir string, parts int) Config {
	t.Helper()
	ps := map[uint32]Partition{}
	for p := 1; p <= parts; p++ {
		ps[uint32(p)] = Partition{Voters: []uint64{1}}
	}
	return Config{
		NodeID: 1, Addr: "127.0.0.1:0", Peers: map[uint64]string{1: "127.0.0.1:0"},
		Partitions: ps, RaftDir: t.TempDir(), DataDir: dataDir, TickMS: 5,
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

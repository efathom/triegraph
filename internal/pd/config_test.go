package pd

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadConfigRoundTrips(t *testing.T) {
	p := filepath.Join(t.TempDir(), "pd.json")
	body := `{
	  "node_id": 2,
	  "addr": "127.0.0.1:8002",
	  "peers": {"1":"127.0.0.1:8001","2":"127.0.0.1:8002","3":"127.0.0.1:8003"},
	  "raft_dir": "/var/lib/triegraph/pd",
	  "tick_ms": 100,
	  "save_interval": "3s",
	  "store_retire_after": "45m"
	}`
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != 2 || len(cfg.Peers) != 3 || cfg.RaftDir == "" {
		t.Errorf("cfg = %+v", cfg)
	}
	if cfg.SaveInterval.String() != "3s" {
		t.Errorf("SaveInterval = %v, want 3s", cfg.SaveInterval)
	}
	if cfg.StoreRetireAfter.String() != "45m0s" {
		t.Errorf("StoreRetireAfter = %v, want 45m", cfg.StoreRetireAfter)
	}
}

func TestLoadConfigValidates(t *testing.T) {
	p := filepath.Join(t.TempDir(), "pd.json")
	if err := os.WriteFile(p, []byte(`{"node_id":9,"addr":"a","peers":{"1":"b"},"raft_dir":"/r"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(p); err == nil {
		t.Error("a config whose Peers omit this node was accepted")
	}
	if _, err := LoadConfig(filepath.Join(t.TempDir(), "absent.json")); err == nil {
		t.Error("a missing file was accepted")
	}
}

// The rebalancing knobs: absent, the scheduler's defaults; set, taken; and
// a replica_imbalance of 0 switches rebalancing off.
func TestLoadConfigRebalanceKnobs(t *testing.T) {
	load := func(extra string) Config {
		t.Helper()
		p := filepath.Join(t.TempDir(), "pd.json")
		body := `{"node_id":1,"addr":"a","peers":{"1":"a"},"raft_dir":"/r"` + extra + `}`
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(p)
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	if got := load("").Sizing; got.ReplicaImbalance != 0 || got.NoRebalance || got.MaxMovesPerStore != 0 || got.MaxMoves != 0 {
		t.Errorf("absent: Sizing = %+v, want the defaults", got)
	}
	got := load(`,"replica_imbalance":0.3,"max_moves_per_store":2,"max_moves":4`).Sizing
	if got.ReplicaImbalance != 0.3 || got.NoRebalance || got.MaxMovesPerStore != 2 || got.MaxMoves != 4 {
		t.Errorf("set: Sizing = %+v", got)
	}
	if got := load(`,"replica_imbalance":0`).Sizing; !got.NoRebalance {
		t.Errorf("replica_imbalance 0: Sizing = %+v, want rebalancing off", got)
	}
	p := filepath.Join(t.TempDir(), "pd.json")
	if err := os.WriteFile(p, []byte(`{"node_id":1,"addr":"a","peers":{"1":"a"},"raft_dir":"/r","replica_imbalance":-1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(p); err == nil {
		t.Error("a negative replica_imbalance was accepted")
	}
}

// The scheduler a node opens with rebalances by default, at
// DefaultReplicaImbalance, and not at all when switched off.
func TestSizingRebalanceDefaults(t *testing.T) {
	if got := (SizingConfig{}).scheduler().ReplicaImbalance; got != DefaultReplicaImbalance {
		t.Errorf("default ReplicaImbalance = %v, want %v", got, DefaultReplicaImbalance)
	}
	if got := (SizingConfig{ReplicaImbalance: 0.5, NoRebalance: true}).scheduler().ReplicaImbalance; got != 0 {
		t.Errorf("NoRebalance: ReplicaImbalance = %v, want 0", got)
	}
	got := (SizingConfig{ReplicaImbalance: 0.5, MaxMovesPerStore: 3, MaxMoves: 6}).scheduler()
	if got.ReplicaImbalance != 0.5 || got.MaxMovesPerStore != 3 || got.MaxMoves != 6 {
		t.Errorf("set: %+v", got)
	}
}

// store_down_after sets when a silent store's replicas are rebuilt
// elsewhere; a store is never disconnected for longer than it takes to be
// down. Absent keeps the defaults.
func TestLoadConfigStoreDownAfter(t *testing.T) {
	load := func(extra string) (Config, error) {
		t.Helper()
		p := filepath.Join(t.TempDir(), "pd.json")
		body := `{"node_id":1,"addr":"a","peers":{"1":"a"},"raft_dir":"/r"` + extra + `}`
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadConfig(p)
	}
	cfg, err := load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Timeouts != (Timeouts{}) {
		t.Errorf("absent: Timeouts = %+v, want zero (the defaults)", cfg.Timeouts)
	}
	cfg, err = load(`,"store_down_after":"15s"`)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Timeouts{Disconnect: 15 * time.Second, Down: 15 * time.Second}); cfg.Timeouts != want {
		t.Errorf("15s: Timeouts = %+v, want %+v", cfg.Timeouts, want)
	}
	cfg, err = load(`,"store_down_after":"1h"`)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Timeouts{Disconnect: DefaultTimeouts().Disconnect, Down: time.Hour}); cfg.Timeouts != want {
		t.Errorf("1h: Timeouts = %+v, want %+v", cfg.Timeouts, want)
	}
	for _, bad := range []string{`"0s"`, `"-1m"`, `"soon"`} {
		if _, err := load(`,"store_down_after":` + bad); err == nil {
			t.Errorf("store_down_after %s was accepted", bad)
		}
	}
}

// add_timeout sets how long an add may go without progress; a duration
// string like the others, absent the scheduler's 20 minutes.
func TestLoadConfigAddTimeout(t *testing.T) {
	dir := t.TempDir()
	load := func(extra string) (Config, error) {
		path := filepath.Join(dir, "pd.json")
		body := `{"node_id":1,"addr":"a","peers":{"1":"a"},"raft_dir":"r"` + extra + `}`
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return LoadConfig(path)
	}
	cfg, err := load(`,"add_timeout":"45m"`)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AddTimeout != 45*time.Minute {
		t.Errorf("AddTimeout = %v, want 45m", cfg.AddTimeout)
	}
	if _, err := load(`,"add_timeout":"soon"`); err == nil {
		t.Error("a bad add_timeout was accepted")
	}
	if _, err := load(`,"add_timeout":"-1m"`); err == nil {
		t.Error("a negative add_timeout was accepted")
	}
}

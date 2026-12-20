package pd

import (
	"os"
	"path/filepath"
	"testing"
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

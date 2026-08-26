package cluster

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "cluster.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadConfigRoundTrips(t *testing.T) {
	p := writeTemp(t, `{
	  "node_id": 2,
	  "addr": "127.0.0.1:7002",
	  "peers": {"1": "127.0.0.1:7001", "2": "127.0.0.1:7002", "3": "127.0.0.1:7003"},
	  "partitions": {"1": {"voters": [1, 2, 3]}},
	  "raft_dir": "/var/lib/triegraph/raft",
	  "data_dir": "/var/lib/triegraph/data",
	  "tick_ms": 100
	}`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != 2 || cfg.Addr != "127.0.0.1:7002" {
		t.Errorf("identity = %d/%s, want 2/127.0.0.1:7002", cfg.NodeID, cfg.Addr)
	}
	if len(cfg.Peers) != 3 || cfg.Peers[3] != "127.0.0.1:7003" {
		t.Errorf("peers = %v", cfg.Peers)
	}
	v := cfg.Partitions[1].Voters
	if len(v) != 3 || v[0] != 1 || v[2] != 3 {
		t.Errorf("partition 1 voters = %v, want [1 2 3]", v)
	}
	if cfg.TickMS != 100 {
		t.Errorf("TickMS = %d, want 100", cfg.TickMS)
	}
}

// A bad config must fail at load, not at the first election. An operator
// reads this error; "the cluster never elected a leader" is not an error
// anyone can act on.
func TestLoadConfigValidates(t *testing.T) {
	p := writeTemp(t, `{
	  "node_id": 9,
	  "addr": "127.0.0.1:7009",
	  "peers": {"1": "127.0.0.1:7001"},
	  "partitions": {"1": {"voters": [1]}},
	  "raft_dir": "/r", "data_dir": "/d"
	}`)
	if _, err := LoadConfig(p); err == nil {
		t.Error("a config whose Peers omit this node was accepted")
	}
}

func TestLoadConfigReportsWhereItFailed(t *testing.T) {
	if _, err := LoadConfig(filepath.Join(t.TempDir(), "absent.json")); err == nil {
		t.Error("a missing file was accepted")
	}
	p := writeTemp(t, `{"node_id": `)
	if _, err := LoadConfig(p); err == nil {
		t.Error("malformed JSON was accepted")
	}
}

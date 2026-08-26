package pd

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// LoadConfig reads a PD topology from JSON and validates it.
//
// Validation happens HERE rather than at Open so a typo is an error an
// operator can read, at the moment they made it. The failure mode otherwise
// is a node that starts, logs nothing unusual, and never elects.
func LoadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("pd: read config: %w", err)
	}
	// A shadow type so SaveInterval can be written as "3s" rather than as
	// a nanosecond count nobody gets right by hand.
	var raw struct {
		NodeID       uint64            `json:"node_id"`
		Addr         string            `json:"addr"`
		Peers        map[uint64]string `json:"peers"`
		RaftDir      string            `json:"raft_dir"`
		TickMS       int               `json:"tick_ms"`
		SaveInterval string            `json:"save_interval"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return Config{}, fmt.Errorf("pd: parse %s: %w", path, err)
	}
	cfg := Config{
		NodeID: raw.NodeID, Addr: raw.Addr, Peers: raw.Peers,
		RaftDir: raw.RaftDir, TickMS: raw.TickMS,
	}
	if raw.SaveInterval != "" {
		d, err := time.ParseDuration(raw.SaveInterval)
		if err != nil {
			return Config{}, fmt.Errorf("pd: %s: save_interval: %w", path, err)
		}
		cfg.SaveInterval = d
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("pd: %s: %w", path, err)
	}
	return cfg, nil
}

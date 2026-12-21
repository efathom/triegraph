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
		// Bytes. Absent takes the spec's threshold; 0 switches that
		// policy OFF, which is what a test cluster whose partitions are
		// all tiny and adjacent needs, or PD merges them into one.
		SplitSize *uint64 `json:"split_size"`
		MergeSize *uint64 `json:"merge_size"`
		// Voters per partition the replica policy maintains; absent
		// takes the spec's 3. A cluster bootstrapped with more voters
		// than this is trimmed to it.
		Replicas int `json:"replicas"`
		// How long a store stays down before its id is retired for
		// good, as a duration ("30m"); absent takes 30 minutes.
		StoreRetireAfter string `json:"store_retire_after"`
		// How long a store goes without a heartbeat before PD rebuilds
		// its replicas elsewhere, as a duration; absent takes 30 minutes.
		StoreDownAfter string `json:"store_down_after"`
		// How long an add may go without progress -- its placeholder not
		// made a learner, or its learner's copy and log not moving --
		// before PD abandons it, as a duration; absent takes 20 minutes.
		AddTimeout string `json:"add_timeout"`
		// Rebalancing (design §6): how far from the mean a store's data
		// may be before replicas move, absent 0.2 and 0 OFF; and
		// the moves under way at once per store and in all, absent 1
		// and 2.
		ReplicaImbalance *float64 `json:"replica_imbalance"`
		MaxMovesPerStore int      `json:"max_moves_per_store"`
		MaxMoves         int      `json:"max_moves"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return Config{}, fmt.Errorf("pd: parse %s: %w", path, err)
	}
	cfg := Config{
		NodeID: raw.NodeID, Addr: raw.Addr, Peers: raw.Peers,
		RaftDir: raw.RaftDir, TickMS: raw.TickMS,
	}
	cfg.Sizing.Replicas = raw.Replicas
	if raw.ReplicaImbalance != nil {
		cfg.Sizing.ReplicaImbalance, cfg.Sizing.NoRebalance = *raw.ReplicaImbalance, *raw.ReplicaImbalance == 0
	}
	cfg.Sizing.MaxMovesPerStore, cfg.Sizing.MaxMoves = raw.MaxMovesPerStore, raw.MaxMoves
	if raw.SplitSize != nil {
		cfg.Sizing.SplitSize, cfg.Sizing.NoSplit = *raw.SplitSize, *raw.SplitSize == 0
	}
	if raw.MergeSize != nil {
		cfg.Sizing.MergeSize, cfg.Sizing.NoMerge = *raw.MergeSize, *raw.MergeSize == 0
	}
	if raw.SaveInterval != "" {
		d, err := time.ParseDuration(raw.SaveInterval)
		if err != nil {
			return Config{}, fmt.Errorf("pd: %s: save_interval: %w", path, err)
		}
		cfg.SaveInterval = d
	}
	if raw.StoreRetireAfter != "" {
		d, err := time.ParseDuration(raw.StoreRetireAfter)
		if err != nil {
			return Config{}, fmt.Errorf("pd: %s: store_retire_after: %w", path, err)
		}
		cfg.StoreRetireAfter = d
	}
	if raw.AddTimeout != "" {
		d, err := time.ParseDuration(raw.AddTimeout)
		if err != nil {
			return Config{}, fmt.Errorf("pd: %s: add_timeout: %w", path, err)
		}
		if d <= 0 {
			return Config{}, fmt.Errorf("pd: %s: add_timeout must be positive, not %v", path, d)
		}
		cfg.AddTimeout = d
	}
	if raw.StoreDownAfter != "" {
		d, err := time.ParseDuration(raw.StoreDownAfter)
		if err != nil {
			return Config{}, fmt.Errorf("pd: %s: store_down_after: %w", path, err)
		}
		if d <= 0 {
			return Config{}, fmt.Errorf("pd: %s: store_down_after must be positive, not %v", path, d)
		}
		// A store is disconnected before it is down, never after.
		cfg.Timeouts = Timeouts{Disconnect: min(DefaultTimeouts().Disconnect, d), Down: d}
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("pd: %s: %w", path, err)
	}
	return cfg, nil
}

package cluster

import (
	"encoding/json"
	"fmt"
	"os"
)

// LoadConfig reads a cluster topology from a JSON file and validates it.
//
// Validation happens HERE rather than at Open so a typo is an error an
// operator can read, at the moment they made it. The failure mode otherwise
// is a node that starts, logs nothing unusual, and never elects.
func LoadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("cluster: read config: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		return Config{}, fmt.Errorf("cluster: parse %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("cluster: %s: %w", path, err)
	}
	return cfg, nil
}

//go:build chaos

package cluster

import (
	"log"
	"os"
	"strconv"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/snapfile"
)

// A chaos build reads the log and copy knobs from the environment, so the
// chaos harness can make its processes send partition copies under faults
// within a short run. The knobs are not operator settings and have no JSON
// names (see Config.LogKeepEntries); only a binary built with the chaos tag,
// which the harness builds for itself, reads these variables.
//
//	TRIEGRAPH_CHAOS_LOG_KEEP_ENTRIES     Config.LogKeepEntries
//	TRIEGRAPH_CHAOS_LOG_GC_INTERVAL      Config.LogGCInterval (a Go duration)
//	TRIEGRAPH_CHAOS_HOLD_LAGGING_FOR     Config.HoldLaggingFor (a Go duration)
//	TRIEGRAPH_CHAOS_SNAPSHOT_CHUNK_BYTES snapfile.ChunkBytes
//	TRIEGRAPH_CHAOS_MEMTABLE_BYTES       Config.DataStore, small: memtables of
//	                                     this size and small caches, so a
//	                                     partition of a few MiB is in flushed
//	                                     tables, which is all PD's size
//	                                     estimate (kv.PartitionSize) counts
func init() {
	applyTestKnobs = func(cfg *Config) {
		if v, ok := knob("TRIEGRAPH_CHAOS_LOG_KEEP_ENTRIES", strconv.Atoi); ok {
			cfg.LogKeepEntries = uint64(max(v, 0))
		}
		if v, ok := knob("TRIEGRAPH_CHAOS_LOG_GC_INTERVAL", time.ParseDuration); ok {
			cfg.LogGCInterval = v
		}
		if v, ok := knob("TRIEGRAPH_CHAOS_HOLD_LAGGING_FOR", time.ParseDuration); ok {
			cfg.HoldLaggingFor = v
		}
		if v, ok := knob("TRIEGRAPH_CHAOS_SNAPSHOT_CHUNK_BYTES", strconv.Atoi); ok && v > 0 {
			snapfile.ChunkBytes = v
		}
		if v, ok := knob("TRIEGRAPH_CHAOS_MEMTABLE_BYTES", strconv.Atoi); ok && v > 0 && cfg.DataStore == nil {
			cfg.DataStore = &kv.Options{MemTableSize: int64(v), NumMemtables: 2,
				BlockCacheSize: 8 << 20, NumCompactors: 2}
		}
	}
}

// knob parses one variable, logging and ignoring one it cannot read: a
// typo in the harness should be visible in the node's log, not fatal.
func knob[T any](name string, parse func(string) (T, error)) (T, bool) {
	var zero T
	s := os.Getenv(name)
	if s == "" {
		return zero, false
	}
	v, err := parse(s)
	if err != nil {
		log.Printf("cluster: chaos knob %s=%q: %v; ignored", name, s, err)
		return zero, false
	}
	log.Printf("cluster: chaos knob %s=%s", name, s)
	return v, true
}

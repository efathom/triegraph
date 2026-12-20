package cluster

import (
	"strings"
	"testing"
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

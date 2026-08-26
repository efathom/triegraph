package pd

import (
	"errors"
	"testing"
	"time"
)

// A store that missed one heartbeat has not lost its disk. Collapsing the
// lifecycle to a boolean makes a GC pause indistinguishable from a dead
// machine, and the scheduler then either replicates on every hiccup or
// never replicates at all.
func TestStoreLifecycle(t *testing.T) {
	now := time.Now()
	cfg := DefaultTimeouts()
	for _, c := range []struct {
		name string
		last time.Duration
		want StoreState
	}{
		{"just beat", 0, StoreUp},
		{"within the disconnect window", cfg.Disconnect - time.Second, StoreUp},
		{"past disconnect", cfg.Disconnect + time.Second, StoreDisconnected},
		{"past down", cfg.Down + time.Second, StoreDown},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &Store{ID: 1, LastHeartbeat: now.Add(-c.last)}
			if got := s.StateAt(now, cfg); got != c.want {
				t.Errorf("StateAt = %v, want %v", got, c.want)
			}
		})
	}
}

// An explicitly offlined store stays offline no matter how healthy it looks.
func TestExplicitStatesOverrideHeartbeats(t *testing.T) {
	now := time.Now()
	for _, st := range []StoreState{StoreOffline, StoreTombstone} {
		s := &Store{ID: 1, LastHeartbeat: now, Explicit: st}
		if got := s.StateAt(now, DefaultTimeouts()); got != st {
			t.Errorf("StateAt with Explicit=%v = %v; a fresh heartbeat must not clear it", st, got)
		}
	}
}

// The epoch is what makes a stale operator detectable.
func TestCheckEpochRejectsStaleViews(t *testing.T) {
	d := NewDirectory()
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, ConfVer: 7}

	if err := d.CheckEpoch(1, 7); err != nil {
		t.Errorf("the current epoch was rejected: %v", err)
	}
	if err := d.CheckEpoch(1, 6); !errors.Is(err, ErrEpochStale) {
		t.Errorf("CheckEpoch(stale) = %v, want ErrEpochStale", err)
	}
	if err := d.CheckEpoch(1, 8); err == nil {
		t.Error("an epoch ahead of the directory was accepted")
	}
	if err := d.CheckEpoch(99, 1); err == nil {
		t.Error("an unknown partition was accepted")
	}
}

// Clone must be deep: the scheduler reads a snapshot while the apply loop
// mutates the live directory.
func TestDirectoryCloneIsDeep(t *testing.T) {
	d := NewDirectory()
	d.Partitions[1] = PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, ConfVer: 1}
	d.Stores[1] = &Store{ID: 1, Addr: "a"}

	c := d.Clone()
	c.Partitions[1].Voters[0] = 99
	c.Stores[1].Addr = "b"

	if d.Partitions[1].Voters[0] != 1 {
		t.Error("Clone shared the voter slice")
	}
	if d.Stores[1].Addr != "a" {
		t.Error("Clone shared the Store pointer")
	}
}

func TestHasVoter(t *testing.T) {
	p := PartitionMeta{ID: 1, Voters: []uint64{2, 5}}
	if !p.HasVoter(5) || p.HasVoter(3) {
		t.Error("HasVoter is wrong")
	}
}

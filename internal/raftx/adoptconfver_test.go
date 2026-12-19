package raftx

import (
	"errors"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
)

// A group that started with no saved ConfVer takes PD's only once it has
// applied everything committed: a conf change still to apply would
// otherwise be counted on top of PD's count, which already holds it.
func TestAdoptConfVerWaitsUntilTheCommittedLogIsApplied(t *testing.T) {
	st := NewMemStorage()
	tr := &recordingTransport{}
	g, err := StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Peers: []raft.Peer{{ID: 1}}, Storage: st,
		Apply: func(uint64, []byte) error { return nil }, Transport: tr, TickMS: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader elected", func() bool { return g.LeaderID() == 1 })
	for range 3 {
		if err := g.Propose([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	last, err := st.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "proposals applied", func() bool { return g.AppliedIndex() >= last })
	cs := g.ConfState()
	g.Stop()
	// What a store written before the ConfVer was kept holds.
	if err := st.SetConfState(cs, 0, 0); err != nil {
		t.Fatal(err)
	}

	// Restarted with nothing applied, and a ticker that never fires: the
	// first thing the loop does is the request below, before it has
	// applied any of the committed log.
	g, err = StartGroup(GroupConfig{
		PartitionID: 1, Self: 1, Storage: st, Applied: 0, AppliedKnown: true,
		Apply: func(uint64, []byte) error { return nil }, Transport: tr, TickMS: int(time.Hour / time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()
	if !g.NeedsConfVer() {
		t.Fatal("a group started with no saved ConfVer does not need one")
	}
	adopted, err := g.AdoptConfVer(5)
	if adopted || !errors.Is(err, ErrBehindCommit) {
		t.Fatalf("adopt with the committed log unapplied = %v, %v; want ErrBehindCommit", adopted, err)
	}
	waitFor(t, "the log applied", func() bool { return g.AppliedIndex() >= last })
	if adopted, err := g.AdoptConfVer(5); !adopted || err != nil {
		t.Fatalf("adopt once caught up = %v, %v; want adopted", adopted, err)
	}
	if v, at := st.ConfVer(); v != 5 || at != last {
		t.Errorf("saved conf_ver %d at %d, want 5 at %d", v, at, last)
	}
	if g.NeedsConfVer() {
		t.Error("the group still needs a ConfVer after adopting one")
	}
}

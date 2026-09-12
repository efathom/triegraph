package pd

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

func TestApplyPutStoreAndPartition(t *testing.T) {
	s := NewState()
	b, err := EncodePutStore(&Store{ID: 1, Addr: "a", LastHeartbeat: time.UnixMilli(5)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(1, b); err != nil {
		t.Fatal(err)
	}
	b, err = EncodePutPartition(PartitionMeta{ID: 7, Voters: []uint64{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(2, b); err != nil {
		t.Fatal(err)
	}

	d := s.Directory()
	if d.Stores[1].Addr != "a" {
		t.Errorf("store 1 = %+v", d.Stores[1])
	}
	if len(d.Partitions[7].Voters) != 3 {
		t.Errorf("partition 7 = %+v", d.Partitions[7])
	}
	if s.AppliedIndex() != 2 {
		t.Errorf("applied index = %d, want 2", s.AppliedIndex())
	}
}

// The epoch is the GROUP's when a report carries one, and counted by the
// state machine only until then. It used to be owned outright by the state
// machine, and was then a different number from the one the store checks
// operators against.
func TestConfVerFollowsTheGroupWhenReported(t *testing.T) {
	s := NewState()
	put := func(voters []uint64, claimed uint64) {
		t.Helper()
		b, err := EncodePutPartition(PartitionMeta{ID: 1, Voters: voters, ConfVer: claimed})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(s.AppliedIndex()+1, b); err != nil {
			t.Fatal(err)
		}
	}

	// A bootstrap carries no epoch: PD counts for itself.
	put([]uint64{1, 2, 3}, 0)
	if got := s.Directory().Partitions[1].ConfVer; got != 1 {
		t.Fatalf("first membership landed at conf_ver %d, want 1", got)
	}
	put([]uint64{1, 2, 3, 4}, 0)
	if got := s.Directory().Partitions[1].ConfVer; got != 2 {
		t.Errorf("conf_ver after a change = %d, want 2", got)
	}
	// Re-applying the SAME membership must not bump it: heartbeats replay
	// current state constantly.
	put([]uint64{1, 2, 3, 4}, 0)
	if got := s.Directory().Partitions[1].ConfVer; got != 2 {
		t.Errorf("conf_ver after a no-op put = %d, want it unchanged at 2", got)
	}
	// The leader reports the group's own count: that is the number.
	put([]uint64{1, 2, 3, 4}, 7)
	if got := s.Directory().Partitions[1].ConfVer; got != 7 {
		t.Errorf("conf_ver after the group reported 7 = %d, want 7", got)
	}
}

func TestLeaderUpdateDoesNotBumpConfVer(t *testing.T) {
	s := NewState()
	b, _ := EncodePutPartition(PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}})
	_ = s.Apply(1, b)
	b, _ = EncodePutPartition(PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, Leader: 2})
	_ = s.Apply(2, b)

	p := s.Directory().Partitions[1]
	if p.Leader != 2 {
		t.Errorf("leader = %d, want 2", p.Leader)
	}
	if p.ConfVer != 1 {
		t.Errorf("a leader change moved conf_ver to %d; only membership may", p.ConfVer)
	}
}

func TestWatermarkIsMonotonic(t *testing.T) {
	s := NewState()
	for _, w := range []int64{100, 200, 150, 300} {
		b, err := EncodeSetWatermark(w)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(s.AppliedIndex()+1, b); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.Watermark(); got != 300 {
		t.Errorf("watermark = %d, want 300 — a lower value moved it backwards", got)
	}
}

// An unrecognised command must be an ERROR, not a skipped entry.
func TestApplyRejectsGarbage(t *testing.T) {
	s := NewState()
	if err := s.Apply(1, []byte("not a protobuf")); err == nil {
		t.Error("garbage was applied silently")
	}
	if s.AppliedIndex() != 0 {
		t.Error("a failed apply advanced the applied index")
	}
}

func TestSnapshotRoundTrips(t *testing.T) {
	s := NewState()
	b, _ := EncodePutStore(&Store{ID: 3, Addr: "c"})
	_ = s.Apply(1, b)
	b, _ = EncodePutPartition(PartitionMeta{ID: 9, Voters: []uint64{3}})
	_ = s.Apply(2, b)
	b, _ = EncodeSetWatermark(4242)
	_ = s.Apply(3, b)

	idx, data, err := s.SnapshotAt()
	if err != nil {
		t.Fatal(err)
	}
	if idx != 3 {
		t.Errorf("SnapshotAt index = %d, want 3", idx)
	}
	restored := NewState()
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	if restored.Watermark() != 4242 {
		t.Errorf("watermark after restore = %d, want 4242", restored.Watermark())
	}
	if restored.AppliedIndex() != 3 {
		t.Errorf("applied index after restore = %d, want 3", restored.AppliedIndex())
	}
	d := restored.Directory()
	if d.Stores[3].Addr != "c" || d.Partitions[9].ConfVer != 1 {
		t.Errorf("directory after restore = %+v", d)
	}
}

func TestRemoveStore(t *testing.T) {
	s := NewState()
	b, _ := EncodePutStore(&Store{ID: 1, Addr: "a"})
	_ = s.Apply(1, b)
	b, _ = EncodeRemoveStore(1)
	_ = s.Apply(2, b)
	if _, ok := s.Directory().Stores[1]; ok {
		t.Error("the store survived removal")
	}
}

// GATE: every error PD's state machine returns is a VERDICT, never a fault.
//
// raftx stops a group on an apply error it was not told is deterministic,
// which is right for a failed disk and catastrophic here: every error below
// is computed from bytes that came off the Raft log, so all three PD replicas
// reach it at the same instant and the cluster is left with no timestamp
// oracle and no directory. The symptom surfaces a layer away — workers unable
// to begin a transaction — and the groups themselves die silently.
//
// This is the regression test for exactly that, which aborted a 30-minute
// exit-gate run after PD lost quorum permanently ~6 minutes in.
func TestApplyErrorsAreRejectionsNotFaults(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"undecodable command", []byte{0xff, 0xfe, 0xfd}},
		{"recognised envelope, no command inside", mustMarshal(t, &rpc.PdCommand{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewState()
			err := s.Apply(1, tc.data)
			if err == nil {
				t.Fatal("expected an error")
			}
			if !raftx.IsRejection(err) {
				t.Fatalf("Apply returned an UNMARKED error, which stops the group "+
					"on every replica at once: %v", err)
			}
		})
	}
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

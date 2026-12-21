package pd

import (
	"strings"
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

// RemoveStore retires an id rather than forgetting it: a forgotten id
// would be accepted again by the next heartbeat that named it.
func TestRemoveStore(t *testing.T) {
	s := NewState()
	b, _ := EncodePutStore(&Store{ID: 1, Addr: "a"})
	_ = s.Apply(1, b)
	b, _ = EncodeRemoveStore(1)
	_ = s.Apply(2, b)
	_ = s.Apply(3, b) // idempotent
	if st, ok := s.Directory().Stores[1]; !ok || st.Explicit != StoreTombstone {
		t.Fatalf("store 1 after removal = %+v, want a tombstone", st)
	}
	b, _ = EncodePutStore(&Store{ID: 1, Addr: "a"})
	if err := s.Apply(4, b); err == nil || !raftx.IsRejection(err) {
		t.Errorf("a put of a retired store = %v, want a rejection", err)
	}
}

// A store's incarnation and retirement are replicated state: a PD that
// restored from a snapshot refuses a wrong incarnation and a retired id
// just as the one that took it did.
func TestARestoredPDKeepsStoreIdentities(t *testing.T) {
	s := NewState()
	b, _ := EncodePutStore(&Store{ID: 4, Addr: "a", Incarnation: 0xA1, LastHeartbeat: time.UnixMilli(7_000)})
	_ = s.Apply(1, b)
	b, _ = EncodePutStore(&Store{ID: 5, Addr: "b", Incarnation: 0xB2})
	_ = s.Apply(2, b)
	b, _ = EncodeRemoveStore(5)
	_ = s.Apply(3, b)
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewState()
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	b, _ = EncodePutStore(&Store{ID: 4, Addr: "a", Incarnation: 0xC3})
	err = restored.Apply(4, b)
	want := "pd: store 4 was re-created with an empty data directory; give it a new id"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a wrong incarnation after a restore = %v, want %q", err, want)
	}
	b, _ = EncodePutStore(&Store{ID: 5, Addr: "b", Incarnation: 0xB2})
	if err := restored.Apply(5, b); err == nil {
		t.Error("a retired store was accepted after a restore")
	}
	if got := restored.Directory().Stores[4].Incarnation; got != 0xA1 {
		t.Errorf("restored incarnation = %#x, want 0xa1", got)
	}
	// The last heartbeat too: RetireStore is conditional on it, and a
	// restored PD that lost it would retire nothing, or the wrong store.
	if got := restored.Directory().Stores[4].LastHeartbeat; !got.Equal(time.UnixMilli(7_000)) {
		t.Errorf("restored last heartbeat = %v, want %v", got, time.UnixMilli(7_000))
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

// A retirement is decided on the store's last heartbeat as PD saw it. A
// heartbeat applied between that decision and the retirement's apply
// means the store is alive: the retirement does nothing.
func TestAHeartbeatBeforeTheRetirementKeepsTheStore(t *testing.T) {
	s := NewState()
	seen := time.UnixMilli(1_000)
	b, _ := EncodePutStore(&Store{ID: 4, Addr: "a", Incarnation: 9, LastHeartbeat: seen})
	_ = s.Apply(1, b)
	retire, _ := EncodeRetireStore(4, seen)
	b, _ = EncodePutStore(&Store{ID: 4, Addr: "a", Incarnation: 9, LastHeartbeat: seen.Add(time.Hour)})
	_ = s.Apply(2, b) // the heartbeat lands first
	if err := s.Apply(3, retire); err != nil {
		t.Fatal(err)
	}
	if got := s.Directory().Stores[4].Explicit; got == StoreTombstone {
		t.Fatal("a store that heartbeated after the decision was retired")
	}
	// Decided on the heartbeat PD holds, it applies, and stays applied.
	retire, _ = EncodeRetireStore(4, seen.Add(time.Hour))
	_ = s.Apply(4, retire)
	_ = s.Apply(5, retire)
	if got := s.Directory().Stores[4].Explicit; got != StoreTombstone {
		t.Errorf("store 4 is %v after a retirement on its last heartbeat, want tombstone", got)
	}
	// Nor does it retire a store an operator has taken over since.
	b, _ = EncodePutStore(&Store{ID: 5, Addr: "b", LastHeartbeat: seen, Explicit: StoreOffline})
	_ = s.Apply(6, b)
	retire, _ = EncodeRetireStore(5, seen)
	_ = s.Apply(7, retire)
	if got := s.Directory().Stores[5].Explicit; got != StoreOffline {
		t.Errorf("a drained store is %v after a retirement, want offline", got)
	}
}

// A rebalance move is recorded as it starts and forgotten when it ends; a
// clear for another move of the same partition leaves the record alone,
// and the record survives a snapshot.
func TestAMoveIsRecordedUntilItIsCleared(t *testing.T) {
	s := NewState()
	var index uint64
	apply := func(b []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		index++
		if err := s.Apply(index, b); err != nil {
			t.Fatal(err)
		}
	}
	m := Move{Partition: 7, Source: 1, Target: 4}
	apply(EncodePutMove(m))
	if got := s.Directory().Moves[7]; got != m {
		t.Fatalf("Moves[7] = %+v, want %+v", got, m)
	}
	apply(EncodeClearMove(Move{Partition: 7, Source: 1, Target: 5}))
	if got := s.Directory().Moves[7]; got != m {
		t.Fatalf("a clear of another move dropped the record: %+v", got)
	}

	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewState()
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if got := restored.Directory().Moves[7]; got != m {
		t.Fatalf("restored Moves[7] = %+v, want %+v", got, m)
	}

	apply(EncodeClearMove(m))
	if _, ok := s.Directory().Moves[7]; ok {
		t.Fatal("the move's own clear left its record")
	}
}

package pd

import (
	"testing"

	"triegraph/internal/kv"
)

func stateWithOnePartition(t *testing.T) *State {
	t.Helper()
	s := NewState()
	b, err := EncodePutPartition(PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Range: kv.FullRange(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(1, b); err != nil {
		t.Fatal(err)
	}
	return s
}

// Both ranges change together, and the keyspace stays exactly covered.
func TestApplySplitUpdatesBothRangesAtOnce(t *testing.T) {
	s := stateWithOnePartition(t)
	b, err := EncodeApplySplit(1, 2, 500)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(2, b); err != nil {
		t.Fatal(err)
	}

	d := s.Directory()
	if got := d.Partitions[1].Range; got != (kv.VIDRange{Lo: 0, Hi: 500}) {
		t.Errorf("old range = %+v, want [0,500)", got)
	}
	if got := d.Partitions[2].Range; got != (kv.VIDRange{Lo: 500, Hi: ^uint64(0)}) {
		t.Errorf("new range = %+v, want [500,inf)", got)
	}
	if err := d.Coverage(); err != nil {
		t.Errorf("the split left the keyspace uncovered: %v", err)
	}
	if len(d.Partitions[2].Voters) != 3 {
		t.Errorf("new partition has %d voters, want the old one's 3", len(d.Partitions[2].Voters))
	}
	if d.Partitions[1].ConfVer != 1 {
		t.Errorf("the split moved the old partition's epoch to %d; the epoch is the "+
			"group's membership count and a split is not a membership change", d.Partitions[1].ConfVer)
	}
}

func TestApplyMergeRemovesTheDonor(t *testing.T) {
	s := stateWithOnePartition(t)
	b, _ := EncodeApplySplit(1, 2, 500)
	_ = s.Apply(2, b)

	b, err := EncodeApplyMerge(1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(3, b); err != nil {
		t.Fatal(err)
	}
	d := s.Directory()
	if _, ok := d.Partitions[2]; ok {
		t.Error("the donor survived the merge")
	}
	if got := d.Partitions[1].Range; got != kv.FullRange() {
		t.Errorf("acceptor range = %+v, want the whole keyspace", got)
	}
	if err := d.Coverage(); err != nil {
		t.Errorf("the merge left the keyspace uncovered: %v", err)
	}
}

// A split that would break coverage must be refused by the state machine.
func TestApplySplitRefusesAnIllegalCut(t *testing.T) {
	s := stateWithOnePartition(t)
	for _, c := range []struct {
		name string
		at   uint64
	}{
		{"at the low bound", 0},
		{"at the high bound", ^uint64(0)},
	} {
		t.Run(c.name, func(t *testing.T) {
			b, _ := EncodeApplySplit(1, 9, c.at)
			if err := s.Apply(s.AppliedIndex()+1, b); err == nil {
				t.Error("an illegal cut was applied")
			}
		})
	}
}

// Ids are never reused, so a merged-away id must not come back.
func TestMergedPartitionIDIsNotReused(t *testing.T) {
	s := stateWithOnePartition(t)
	b, _ := EncodeApplySplit(1, 2, 500)
	_ = s.Apply(2, b)
	b, _ = EncodeApplyMerge(1, 2)
	_ = s.Apply(3, b)

	if s.NextPartitionID() <= 2 {
		t.Errorf("NextPartitionID = %d after partition 2 was merged away; ids must never be reused",
			s.NextPartitionID())
	}
}

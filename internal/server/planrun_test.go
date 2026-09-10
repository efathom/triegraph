package server

import (
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

func dirFor(parts map[uint32]pd.PartitionMeta) *pd.Directory {
	d := pd.NewDirectory()
	for id, p := range parts {
		p.ID = id
		if p.Range.Empty() {
			p.Range = kv.FullRange()
		}
		d.Partitions[id] = p
	}
	return d
}

func targets(t *testing.T, d *pd.Directory) map[uint32]uint64 {
	t.Helper()
	topo, _, err := planRun(d)
	if err != nil {
		t.Fatal(err)
	}
	out := map[uint32]uint64{}
	for _, tp := range topo {
		out[tp.GetPartition()] = tp.GetNode()
	}
	return out
}

// With a learner available, an analytics run must land on it. That is the
// entire point of attaching one: W2 load that reaches a voter is W2 load
// that can slow W1, which is what the M3 exit gate measures.
func TestPIERunPrefersALearner(t *testing.T) {
	d := dirFor(map[uint32]pd.PartitionMeta{
		1: {Voters: []uint64{1, 2, 3}, Leader: 1, Learners: []uint64{4}},
	})
	if got := targets(t, d)[1]; got != 4 {
		t.Errorf("partition 1 ran on node %d, want the learner 4", got)
	}
}

// With no learner it must fall back to a voter and behave exactly as
// before. Every existing single-node and cluster run depends on this.
func TestPIERunFallsBackToAVoter(t *testing.T) {
	d := dirFor(map[uint32]pd.PartitionMeta{
		1: {Voters: []uint64{2, 3, 1}, Leader: 3},
	})
	if got := targets(t, d)[1]; got != 3 {
		t.Errorf("partition 1 ran on node %d, want the leader 3", got)
	}
}

// The choice must be deterministic, so a retry of the same run asks the
// same nodes rather than reshuffling the topology underneath it -- the
// same reason the voter fallback sorts.
func TestLearnerChoiceIsDeterministic(t *testing.T) {
	d := dirFor(map[uint32]pd.PartitionMeta{
		1: {Voters: []uint64{1, 2, 3}, Leader: 1, Learners: []uint64{7, 5, 9}},
	})
	first := targets(t, d)[1]
	if first != 5 {
		t.Errorf("chose learner %d, want the lowest id 5", first)
	}
	for i := 0; i < 5; i++ {
		if got := targets(t, d)[1]; got != first {
			t.Fatalf("run %d chose %d, first chose %d", i, got, first)
		}
	}
}

// Each partition chooses independently: a cluster part-way through
// attaching learners must put the partitions that have one on it and the
// rest on voters, rather than falling back wholesale.
func TestEachPartitionChoosesItsOwnTarget(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{
		ID: 1, Voters: []uint64{1, 2, 3}, Leader: 1, Learners: []uint64{4},
		Range: kv.VIDRange{Lo: 0, Hi: 100},
	}
	d.Partitions[2] = pd.PartitionMeta{
		ID: 2, Voters: []uint64{1, 2, 3}, Leader: 2,
		Range: kv.VIDRange{Lo: 100, Hi: 200},
	}
	got := targets(t, d)
	if got[1] != 4 {
		t.Errorf("partition 1 ran on %d, want the learner 4", got[1])
	}
	if got[2] != 2 {
		t.Errorf("partition 2 ran on %d, want its leader 2", got[2])
	}
}

// A partition with learners but no voters is still skipped: it is
// half-born and holds no rows, and a learner of nothing can answer
// nothing.
func TestAPartitionWithOnlyLearnersIsSkipped(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{
		ID: 1, Learners: []uint64{4}, Range: kv.FullRange(),
	}
	if _, _, err := planRun(d); err == nil {
		t.Error("a directory holding only a voterless partition planned a run")
	}
}

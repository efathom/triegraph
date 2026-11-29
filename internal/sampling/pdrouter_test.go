package sampling

import (
	"context"
	"errors"
	"slices"
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

type fixedDirectory struct {
	d           *pd.Directory
	invalidated int
}

func (f *fixedDirectory) Directory(context.Context) (*pd.Directory, error) { return f.d, nil }
func (f *fixedDirectory) InvalidateDirectory()                             { f.invalidated++ }

// A learner is preferred over every voter, the leader over the other
// voters, and the lowest voter is the last resort -- so analytics reads
// stay off the OLTP replicas whenever there is anywhere else to go.
func TestPDRouterPrefersLearnerThenLeaderThenLowestVoter(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{3, 1, 2}, Learners: []uint64{9, 8}, Leader: 2,
		Range: kv.VIDRange{Lo: 0, Hi: 100}}
	d.Partitions[2] = pd.PartitionMeta{ID: 2, Voters: []uint64{3, 2}, Leader: 2,
		Range: kv.VIDRange{Lo: 100, Hi: 200}}
	d.Partitions[3] = pd.PartitionMeta{ID: 3, Voters: []uint64{3, 2}, Leader: 7, // a leader that is no longer a voter
		Range: kv.VIDRange{Lo: 200, Hi: 300}}
	src := &fixedDirectory{d: d}
	r := &pdRouter{pc: src, self: 1}
	ctx := context.Background()
	for pid, want := range map[uint32]uint64{1: 8, 2: 2, 3: 2} {
		got, err := r.Serve(ctx, pid)
		if err != nil || got != want {
			t.Errorf("Serve(%d) = %d, %v; want %d", pid, got, err, want)
		}
	}
	if _, err := r.Serve(ctx, 4); !errors.Is(err, ErrUnknownPartition) {
		t.Errorf("an unknown partition: %v, want ErrUnknownPartition", err)
	}
	if pid, err := r.Route(ctx, 150); err != nil || pid != 2 {
		t.Errorf("Route(150) = %d, %v", pid, err)
	}
	if _, err := r.Route(ctx, 1000); err == nil {
		t.Error("an uncovered vid routed")
	}
	want := []PartitionInfo{{1, kv.VIDRange{Lo: 0, Hi: 100}}, {2, kv.VIDRange{Lo: 100, Hi: 200}}, {3, kv.VIDRange{Lo: 200, Hi: 300}}}
	if parts, err := r.Partitions(ctx); err != nil || !slices.Equal(parts, want) {
		t.Errorf("Partitions = %v, %v; want every partition in the directory with its range, ascending", parts, err)
	}
	r.Invalidate()
	if src.invalidated != 1 {
		t.Error("Invalidate did not reach the directory source")
	}
}

package pie

import (
	"context"
	"errors"
	"testing"

	"triegraph/internal/analytics"
)

// Two partitions joined by one boundary edge: 1 -> 2 -> 3, split 1|{2,3}.
// Every vertex must end at 3, which requires messages to cross both ways.
func TestRunReachesFixpointAcrossPartitions(t *testing.T) {
	frags := []FragmentView{
		&memFragment{
			pid:     1,
			graph:   analytics.NewMapGraph(map[uint64][]uint64{1: {2}}),
			owns:    map[uint64]bool{1: true},
			ownerOf: map[uint64]PartitionID{2: 2, 3: 2},
		},
		&memFragment{
			pid:     2,
			graph:   analytics.NewMapGraph(map[uint64][]uint64{2: {3}, 3: {1}}),
			owns:    map[uint64]bool{2: true, 3: true},
			ownerOf: map[uint64]PartitionID{1: 1},
		},
	}
	x := NewInProc[uint64]([]PartitionID{1, 2})
	r := NewRuntime[uint64, struct{}](Options{MaxSupersteps: 50}, NewInProcBarrier[struct{}]([]PartitionID{1, 2}))

	res, err := r.Run(context.Background(), MaxID{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []uint64{1, 2, 3} {
		if res.Values[v] != 3 {
			t.Errorf("vertex %d = %d, want 3 (the component maximum)", v, res.Values[v])
		}
	}
	if res.Supersteps == 0 {
		t.Error("Supersteps = 0; crossing a partition boundary requires at least one")
	}
	// Exact volume, not just non-zero: partition 1 sends {2,1} once at
	// superstep 0, partition 2 sends {1,1} once at superstep 0, and vertex 1's
	// raised value (1 -> 3) crosses once more at superstep 1 to {2,2}. A stale
	// State.Out surviving a converged IncEval would resend and double-count
	// one of these — this pins the true boundary volume at 3, not 4.
	if res.Messages != 3 {
		t.Errorf("Messages = %d, want 3: two PEval boundary messages plus one raised value crossing at superstep 1", res.Messages)
	}
}

// A single partition with no boundary converges immediately.
func TestRunConvergesWithoutMessages(t *testing.T) {
	frags := []FragmentView{&memFragment{
		pid:   1,
		graph: analytics.NewMapGraph(map[uint64][]uint64{1: {2}, 2: {3}}),
		owns:  map[uint64]bool{1: true, 2: true, 3: true},
	}}
	x := NewInProc[uint64]([]PartitionID{1})
	res, err := NewRuntime[uint64, struct{}](Options{MaxSupersteps: 50}, NewInProcBarrier[struct{}]([]PartitionID{1})).
		Run(context.Background(), MaxID{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	if res.Messages != 0 {
		t.Errorf("Messages = %d, want 0: nothing crosses a partition here", res.Messages)
	}
}

// A run that will not settle must stop with a clear error, not spin forever.
func TestRunStopsAtTheSuperstepCap(t *testing.T) {
	frags := []FragmentView{&memFragment{
		pid:   1,
		graph: analytics.NewMapGraph(map[uint64][]uint64{1: {1}}),
		owns:  map[uint64]bool{1: true},
	}}
	x := NewInProc[uint64]([]PartitionID{1})
	_, err := NewRuntime[uint64, struct{}](Options{MaxSupersteps: 3}, NewInProcBarrier[struct{}]([]PartitionID{1})).
		Run(context.Background(), neverConverges{}, frags, x.For, x.Release)
	if !errors.Is(err, ErrNoFixpoint) {
		t.Fatalf("err = %v, want ErrNoFixpoint", err)
	}
}

// neverConverges always reports "changed", so only the cap can stop it.
type neverConverges struct{}

func (neverConverges) PEval(ctx context.Context, frag FragmentView) (State[uint64], struct{}) {
	return State[uint64]{Value: map[uint64]uint64{}}, struct{}{}
}
func (neverConverges) IncEval(ctx context.Context, frag FragmentView, st State[uint64], msgs []Msg[uint64], global struct{}) (State[uint64], struct{}, bool) {
	return st, struct{}{}, false
}
func (neverConverges) Combine(locals []struct{}) struct{} { return struct{}{} }
func (neverConverges) Assemble(partials []State[uint64]) map[uint64]uint64 {
	return map[uint64]uint64{}
}

// A fragment that records an owner-resolution failure must abort the run. A
// run that continues past it silently drops boundary edges and returns a
// partition-local answer that looks like a clean fixpoint.
func TestRunAbortsWhenAFragmentRecordsAnError(t *testing.T) {
	// Vertex 1 has two neighbours: 8, whose owner cannot be resolved, and 9,
	// which resolves cleanly to partition 2. If the Err() check in Runtime.Run
	// were misplaced to run after Send instead of before it, the message for
	// the *resolvable* neighbour (9) would still ship to partition 2 even
	// though the run aborts — a fixture with only the unresolvable neighbour
	// can't catch that, because there would be nothing in the batch to leak
	// either way.
	frags := []FragmentView{&memFragment{
		pid:       1,
		graph:     analytics.NewMapGraph(map[uint64][]uint64{1: {8, 9}}),
		owns:      map[uint64]bool{1: true},
		ownerOf:   map[uint64]PartitionID{9: 2},
		failOwner: true,
	}}
	x := NewInProc[uint64]([]PartitionID{1, 2})
	_, err := NewRuntime[uint64, struct{}](Options{MaxSupersteps: 5}, NewInProcBarrier[struct{}]([]PartitionID{1, 2})).
		Run(context.Background(), MaxID{}, frags, x.For, x.Release)
	if err == nil {
		t.Fatal("Run succeeded despite a fragment reporting an unresolvable owner")
	}
	// The resolvable neighbour's message must not have shipped: the abort
	// check must run before Send, not after.
	if got := x.For(2).Received(0); got != 0 {
		t.Fatalf("partition 2 received %d messages for superstep 0, want 0 — a fragment that records an error must never ship even the messages it did manage to resolve", got)
	}
}

// The runtime folds each fragment's aggregate at the barrier and hands the
// result to the next superstep. Without it PageRank cannot know the global
// vertex count, and no fragment can see one.
func TestRunFoldsAggregatesAcrossFragments(t *testing.T) {
	frags := []FragmentView{
		&memFragment{pid: 1, graph: analytics.NewMapGraph(map[uint64][]uint64{1: {2}}),
			owns: map[uint64]bool{1: true}, ownerOf: map[uint64]PartitionID{2: 2}},
		&memFragment{pid: 2, graph: analytics.NewMapGraph(map[uint64][]uint64{2: {1}}),
			owns: map[uint64]bool{2: true}, ownerOf: map[uint64]PartitionID{1: 1}},
	}
	x := NewInProc[uint64]([]PartitionID{1, 2})
	res, err := NewRuntime[uint64, int](Options{MaxSupersteps: 20}, NewInProcBarrier[int]([]PartitionID{1, 2})).
		Run(context.Background(), countingAlg{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	// Each fragment owns one vertex, so the folded count must be 2 — a value
	// neither fragment could produce alone.
	if res.Values[0] != 2 {
		t.Errorf("folded aggregate = %d, want 2", res.Values[0])
	}
}

// countingAlg records the global vertex count it was handed, proving the fold
// reached IncEval rather than staying local.
type countingAlg struct{}

func (countingAlg) PEval(ctx context.Context, frag FragmentView) (State[uint64], int) {
	n := 0
	frag.Vertices(func(uint64) bool { n++; return true })
	return State[uint64]{Value: map[uint64]uint64{}}, n
}

func (countingAlg) IncEval(ctx context.Context, frag FragmentView, st State[uint64],
	msgs []Msg[uint64], global int) (State[uint64], int, bool) {
	st.Value[0] = uint64(global)
	return st, global, true
}

func (countingAlg) Combine(locals []int) int {
	sum := 0
	for _, n := range locals {
		sum += n
	}
	return sum
}

func (countingAlg) Assemble(partials []State[uint64]) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, p := range partials {
		for v, val := range p.Value {
			out[v] = val
		}
	}
	return out
}

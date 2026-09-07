package pie

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/analytics"
)

// NOTE on what proves this refactor safe. There is deliberately no
// "loops versus the old Runtime" test here: after this change Runtime IS a
// driver over loops, so the old coordinator-driven implementation no longer
// exists to compare against. The equivalence gate is the existing suite,
// which pins the numbers exactly rather than loosely — runtime_test.go's
// TestRunReachesFixpointAcrossPartitions asserts Messages == 3 and explains
// why it is 3 and not 4, algo/pagerank_test.go asserts a Graphalytics
// epsilon match, and server/barrier_equivalence_test.go compares two control
// planes for bit equality. A loop that computed anything different fails
// those. The tests below cover only what is NEW: a fragment that fails, and
// a fragment that converges before its neighbours.

// A fragment that cannot continue must abort the run for everyone, promptly
// and with its reason attached.
//
// The two loops here are driven directly, with SEPARATE contexts, and that is
// the whole point of the fixture. Runtime.Run cancels a shared context when
// any loop fails, which unblocks the others whether or not anybody reported
// anything — so a test that went through Runtime would pass against a loop
// that never reports its failure at all, and did. That backstop does not
// exist across a network: a coordinator cannot cancel another node's context,
// and the report is the only thing that tells the healthy fragments the run
// is over. Independent contexts are what make this test see that.
func TestFragmentFailureAbortsTheRun(t *testing.T) {
	// Partition 1 owns vertex 1, whose neighbour 8 has no resolvable owner;
	// partition 2 is healthy and would otherwise wait out its whole deadline.
	failing := &memFragment{
		pid:       1,
		graph:     analytics.NewMapGraph(map[uint64][]uint64{1: {8}}),
		owns:      map[uint64]bool{1: true},
		ownerOf:   map[uint64]PartitionID{},
		failOwner: true,
	}
	healthy := &memFragment{
		pid:     2,
		graph:   analytics.NewMapGraph(map[uint64][]uint64{2: {2}}),
		owns:    map[uint64]bool{2: true},
		ownerOf: map[uint64]PartitionID{1: 1},
	}

	x := NewInProc[uint64]([]PartitionID{1, 2})
	bar := NewInProcBarrier[struct{}]([]PartitionID{1, 2})
	opts := Options{MaxSupersteps: 50}

	// A generous deadline on the HEALTHY loop: if the abort works, almost
	// none of it is used, and the elapsed time below is what tells a reported
	// failure apart from a timeout.
	healthyCtx, cancelHealthy := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancelHealthy()

	healthyErr := make(chan error, 1)
	go func() {
		healthyErr <- NewFragmentLoop[uint64, struct{}](
			MaxID{}, healthy, x.For(2), bar, opts, x.Release).Run(healthyCtx)
	}()

	start := time.Now()
	err := NewFragmentLoop[uint64, struct{}](
		MaxID{}, failing, x.For(1), bar, opts, x.Release).Run(context.Background())
	if err == nil {
		t.Fatal("the failing loop succeeded despite being unable to resolve an owner")
	}
	if !strings.Contains(err.Error(), "partition 1") {
		t.Errorf("err = %v, want the failing partition named", err)
	}

	select {
	case err := <-healthyErr:
		if err == nil {
			t.Fatal("the healthy loop finished cleanly while its neighbour had failed")
		}
		if !errors.Is(err, ErrFragmentFailed) {
			t.Errorf("healthy loop err = %v, want ErrFragmentFailed", err)
		}
		if !strings.Contains(err.Error(), "partition 1") {
			t.Errorf("healthy loop err = %v, want the FAILING partition named", err)
		}
		if errors.Is(err, ErrBarrierInvariant) {
			t.Errorf("healthy loop err = %v, want a reported failure rather than an "+
				"invariant violation — it was told why, it did not time out", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the healthy loop was still waiting %v after its neighbour failed; "+
			"nothing told it the run was over", time.Since(start))
	}
}

// A fragment that has converged locally must keep going while a neighbour is
// still pushing at it. terminate is the coordinator's verdict, never the
// fragment's own — this is the case where the two differ.
//
// Partition 1 owns a single vertex with no out-edges: its IncEval reports
// converged on the first call and never changes again. Partition 2 pushes a
// higher id at it across the boundary. If partition 1 stopped on its own
// verdict it would never absorb that value.
func TestConvergedFragmentKeepsGoingUntilTheBarrierSaysStop(t *testing.T) {
	frags := []FragmentView{
		&memFragment{
			pid:     1,
			graph:   analytics.NewMapGraph(map[uint64][]uint64{1: {}}),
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
	res, err := NewRuntime[uint64, struct{}](Options{MaxSupersteps: 50},
		NewInProcBarrier[struct{}]([]PartitionID{1, 2})).
		Run(context.Background(), MaxID{}, frags, x.For, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	// Vertex 1 has no out-edges, so partition 1 converges immediately — and
	// must still end at 3, which only reaches it across the boundary.
	if res.Values[1] != 3 {
		t.Errorf("vertex 1 = %d, want 3: partition 1 converged early and stopped "+
			"before absorbing what partition 2 pushed at it", res.Values[1])
	}
}

// UnitCodec must refuse bytes rather than shrug: a payload arriving for an
// empty aggregate means the two ends disagree about which algorithm is
// running, and a silent success defers that to a wrong answer later.
func TestUnitCodecRefusesAPayload(t *testing.T) {
	if b := (UnitCodec{}).Encode(struct{}{}); b != nil {
		t.Errorf("Encode = %v, want nil", b)
	}
	if _, err := (UnitCodec{}).Decode(nil); err != nil {
		t.Errorf("Decode(nil) = %v, want no error", err)
	}
	if _, err := (UnitCodec{}).Decode([]byte{1}); err == nil {
		t.Error("Decode accepted a payload for an empty aggregate")
	}
}

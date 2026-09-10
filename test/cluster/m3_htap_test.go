package clustertest

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/server"
)

// The M3 exit gate's third leg: W1 (interactive reads) must not degrade
// when W2 (analytics) runs.
//
// READ THE TWO CLAIMS SEPARATELY. Spec §7.5 says learners exist so that
// "W2/W3 load physically cannot stall W1 commit quorum". That is a
// STRUCTURAL claim -- W2 does not participate in the quorum W1 commits
// through -- and it is provable here, in process, because it is about
// Raft membership rather than about CPU.
//
// The gate's own wording, "zero W1 p99 regression under W2 load", is a
// RESOURCE claim, and this test cannot settle it. Every node in this
// cluster is a goroutine set in one process on one machine, so W1 and W2
// share every core no matter which replica the work is addressed to. The
// p99 delta measured here is reported for what it is: evidence about
// scheduling, not about the isolation a separate analytics node would
// give. A green number here would not prove the gate, and a red one would
// not disprove it.
//
// What this test does assert, and what does fail it:
//   - W2 lands on the learners, not the voters. If it did not, there
//     would be nothing to measure.
//   - W2 actually did work. A run that completed nothing would leave W1
//     looking perfect.
//   - W1 never fails while W2 runs.
func TestW1IsNotDisturbedByW2OnLearners(t *testing.T) {
	const parts = 2
	c := startPieCluster(t, 3, parts, WithLearners(1))
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	// The learner is named in the bootstrap because this harness runs no
	// PD heartbeat loop: the directory comes from Bootstrap rather than
	// from stores reporting their own ConfState, so a learner nobody
	// names here is one the run driver would never route to -- and the
	// run would quietly land on the voters and measure nothing.
	if _, err := p.Client().Bootstrap(ctx, bootstrapWithLearners(parts, []uint64{4})); err != nil {
		t.Fatalf("bootstrap PD: %v", err)
	}
	seedStraddlingCycle(t, ctx, c.Cluster)

	coord := c.Leader(1)
	if coord == nil {
		t.Fatal("no leader for partition 1 to coordinate from")
	}

	// A run must land on the learners, or the rest of this measures nothing.
	res, err := server.RunPIE(ctx, coord, p.Client(), c.svcs[coord.ID()],
		server.PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 50})
	if err != nil {
		t.Fatalf("analytics run: %v", err)
	}
	learners := map[uint64]bool{4: true}
	for _, tp := range res.Topology {
		if !learners[tp.GetNode()] {
			t.Fatalf("partition %d ran on node %d, which is not a learner: "+
				"W2 is on the voters and there is no isolation to measure",
				tp.GetPartition(), tp.GetNode())
		}
	}

	baseline := measureW1(t, ctx, c.Cluster, 3*time.Second, nil)

	// Now the same W1 load with W2 looping on the learners.
	var w2Runs atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := server.RunPIE(ctx, coord, p.Client(), c.svcs[coord.ID()],
				server.PIERequest{Algorithm: "triegraph.maxid", Version: 1, MaxSupersteps: 50}); err == nil {
				w2Runs.Add(1)
			}
		}
	}()

	loaded := measureW1(t, ctx, c.Cluster, 3*time.Second, nil)
	close(stop)
	wg.Wait()

	if w2Runs.Load() == 0 {
		t.Fatal("W2 completed no runs during the loaded phase; W1's numbers " +
			"would look perfect for the wrong reason")
	}

	t.Logf("W1 baseline: p50 %v p95 %v p99 %v over %d reads",
		baseline.p50, baseline.p95, baseline.p99, baseline.n)
	t.Logf("W1 loaded:   p50 %v p95 %v p99 %v over %d reads (W2 completed %d runs)",
		loaded.p50, loaded.p95, loaded.p99, loaded.n, w2Runs.Load())
	if baseline.p99 > 0 {
		t.Logf("W1 p99 delta: %+.1f%% -- scheduling on one machine, NOT a resource-isolation result",
			100*(float64(loaded.p99)/float64(baseline.p99)-1))
	}

	if loaded.failures > 0 {
		t.Errorf("%d W1 reads failed while W2 was running", loaded.failures)
	}
	if loaded.n == 0 {
		t.Error("no W1 reads completed during the loaded phase")
	}
}

type w1Result struct {
	p50, p95, p99 time.Duration
	n, failures   int
}

// measureW1 hammers a voter with point reads behind a read barrier -- the
// shape of an interactive read -- and reports its latency distribution.
func measureW1(t *testing.T, ctx context.Context, c *Cluster, d time.Duration, _ any) w1Result {
	t.Helper()
	leader := c.Leader(1)
	if leader == nil {
		t.Fatal("no leader for partition 1")
	}
	var times []time.Duration
	var failures int
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		start := time.Now()
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := leader.ReadBarrier(rctx, 1)
		if err == nil {
			err = leader.Read(1, func(x *kv.Txn) error {
				_, _ = x.Get(kv.VertexPropKey(1, 1, 1))
				return nil
			})
		}
		cancel()
		if err != nil {
			failures++
			continue
		}
		times = append(times, time.Since(start))
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	return w1Result{
		p50: nearestRank(times, 0.50), p95: nearestRank(times, 0.95),
		p99: nearestRank(times, 0.99), n: len(times), failures: failures,
	}
}

func nearestRank(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted))*q+0.5) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i].Round(time.Microsecond)
}

package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/pie"
)

// A report that lands after the barrier has already been asked to settle is
// the ordinary case once reports travel over a network: a fragment can report
// its counts before another fragment's delivery to it has arrived. The
// coordinator must re-collect rather than fail, and must not release in the
// meantime — an early release looks exactly like convergence and silently
// drops whatever was still in flight.
func TestGRPCBarrierRecollectsWhenAReportArrivesLate(t *testing.T) {
	coord := NewPieServer("run-barrier", 1, 2)
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("run-barrier", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Partition 1 shipped one message; partition 2 has not counted it yet.
	if err := b.Report(ctx, 0, 1, pie.ReportInput[uint64]{Sent: 1, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 0, Local: 20}); err != nil {
		t.Fatal(err)
	}

	settled := make(chan []uint64, 1)
	failed := make(chan error, 1)
	go func() {
		v, _, err := b.Settled(ctx, 0, 1, nil)
		if err != nil {
			failed <- err
			return
		}
		settled <- v
	}()

	select {
	case v := <-settled:
		t.Fatalf("Settled returned %v while sent(1) > received(0)", v)
	case err := <-failed:
		t.Fatalf("Settled failed on the first mismatch instead of re-collecting: %v", err)
	case <-time.After(250 * time.Millisecond):
	}

	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 1, Local: 20}); err != nil {
		t.Fatal(err)
	}

	select {
	case v := <-settled:
		if len(v) != 2 || v[0] != 10 || v[1] != 20 {
			t.Fatalf("Settled = %v, want [10 20] — the aggregates in partition order", v)
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(10 * time.Second):
		t.Fatal("Settled did not return after the late report landed")
	}
}

// A fragment that never reports must surface as the caller's deadline with
// that partition named, not as a hang and not as a release.
func TestGRPCBarrierDeadlineNamesTheSilentPartition(t *testing.T) {
	coord := NewPieServer("run-barrier", 1, 2)
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("run-barrier", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()

	if err := b.Report(ctx, 0, 1, pie.ReportInput[uint64]{Sent: 0, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}

	_, _, err := b.Settled(ctx, 0, 1, nil)
	if err == nil {
		t.Fatal("Settled succeeded with partition 2 never having reported")
	}
	if !errors.Is(err, pie.ErrBarrierInvariant) {
		t.Errorf("err = %v, want pie.ErrBarrierInvariant", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want it to wrap context.DeadlineExceeded", err)
	}
	if !strings.Contains(err.Error(), "partition 2") {
		t.Errorf("err = %v, want the lagging partition named", err)
	}
}

// A repeated Report for the same (run_id, superstep, partition) is a gRPC
// retry, and must not double-count: the coordinator holds a SNAPSHOT per
// triple, not a running sum. Without that, the duplicate below would push
// the totals to sent 2 / received 2 and the barrier would settle on counts
// no fragment ever reported.
func TestGRPCBarrierReportIsIdempotentPerPartition(t *testing.T) {
	coord := NewPieServer("run-barrier", 1, 2)
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("run-barrier", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()

	// Partition 1 shipped two messages and partition 2 has counted only one,
	// so the true totals disagree (2 vs 1) and the barrier must stay shut.
	// Partition 2's report is duplicated: under a coordinator that
	// ACCUMULATED, its received would reach 2, the totals would agree, and
	// the superstep would be released with a message still in flight.
	if err := b.Report(ctx, 0, 1, pie.ReportInput[uint64]{Sent: 2, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 1, Local: 20}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 1, Local: 20}); err != nil {
		t.Fatal(err)
	}

	if _, _, err := b.Settled(ctx, 0, 1, nil); err == nil {
		t.Fatal("the barrier settled: a duplicated report was counted twice, " +
			"so sent and received agreed on totals no fragment reported")
	}
}

// A stale duplicate that arrives after a fresher report must not walk the
// counts backwards. Counts are monotonic within a superstep, so a report
// that would lower either one is old news.
func TestGRPCBarrierIgnoresAStaleReport(t *testing.T) {
	coord := NewPieServer("run-barrier", 1, 2)
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("run-barrier", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := b.Report(ctx, 0, 1, pie.ReportInput[uint64]{Sent: 1, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 1, Local: 20}); err != nil {
		t.Fatal(err)
	}
	// The delivery already landed; this is the pre-delivery snapshot arriving
	// late. Applying it would un-settle a barrier that is complete.
	if err := b.Report(ctx, 0, 2, pie.ReportInput[uint64]{Sent: 0, Received: 0, Local: 20}); err != nil {
		t.Fatal(err)
	}

	got, _, err := b.Settled(ctx, 0, 1, nil)
	if err != nil {
		t.Fatalf("a stale duplicate un-settled the barrier: %v", err)
	}
	if len(got) != 2 || got[0] != 10 || got[1] != 20 {
		t.Fatalf("Settled = %v, want [10 20]", got)
	}
}

// A report for another run must be refused, exactly as Deliver refuses one.
func TestGRPCBarrierRejectsAForeignRun(t *testing.T) {
	coord := NewPieServer("run-barrier", 1)
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("some-other-run", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := b.Report(ctx, 0, 1, pie.ReportInput[uint64]{Sent: 0, Received: 0, Local: 10}); err == nil {
		t.Fatal("a report for a foreign run was accepted")
	}
}

// A PieServer with no participants is a data-plane node, not a coordinator.
// Asking it to settle a barrier must say so rather than block until the
// caller's deadline and report a phantom lagging partition.
func TestGRPCBarrierRefusesANonCoordinator(t *testing.T) {
	coord := NewPieServer("run-barrier")
	client := startBufconnPieServer(t, coord)
	b := NewGRPCBarrier[uint64]("run-barrier", client, pie.Uint64Codec{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, _, err := b.Settled(ctx, 0, 1, nil)
	if err == nil {
		t.Fatal("a server with no participants settled a barrier")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want a configuration error rather than a deadline", err)
	}
}

// The coordinator ends a run only when every participant converged, delivery
// is complete, and nothing was sent for the superstep. Dropping any one of
// the three ends the run while somebody is still changing, which looks
// exactly like a clean fixpoint.
func TestGRPCBarrierTerminatesOnlyWhenEveryPartitionConverged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Partition 2 has not converged: keep going.
	b := newBarrierFixture(t, "run-term-a")
	mustReportRPC(t, ctx, b, 0, 1, pie.ReportInput[uint64]{Local: 10, Converged: true})
	mustReportRPC(t, ctx, b, 0, 2, pie.ReportInput[uint64]{Local: 20, Converged: false})
	if _, terminate, err := b.Settled(ctx, 0, 1, nil); err != nil {
		t.Fatal(err)
	} else if terminate {
		t.Error("the run ended while partition 2 reported it had not converged")
	}

	// Both converged and nothing in flight: over.
	b2 := newBarrierFixture(t, "run-term-b")
	mustReportRPC(t, ctx, b2, 0, 1, pie.ReportInput[uint64]{Local: 10, Converged: true})
	mustReportRPC(t, ctx, b2, 0, 2, pie.ReportInput[uint64]{Local: 20, Converged: true})
	if _, terminate, err := b2.Settled(ctx, 0, 1, nil); err != nil {
		t.Fatal(err)
	} else if !terminate {
		t.Error("every partition converged with nothing in flight, and the run kept going")
	}

	// Converged, but a message is in flight: keep going.
	b3 := newBarrierFixture(t, "run-term-c")
	mustReportRPC(t, ctx, b3, 0, 1, pie.ReportInput[uint64]{Sent: 1, Local: 10, Converged: true})
	mustReportRPC(t, ctx, b3, 0, 2, pie.ReportInput[uint64]{Received: 1, Local: 20, Converged: true})
	if _, terminate, err := b3.Settled(ctx, 0, 1, nil); err != nil {
		t.Fatal(err)
	} else if terminate {
		t.Error("the run ended with a message delivered but not yet consumed")
	}
}

// A reported failure aborts every other fragment immediately, carrying the
// reason. The alternative is that the failed fragment simply stops reporting
// and everyone else spends the caller's entire deadline to be told the wrong
// thing: that a partition was silent, rather than why.
func TestGRPCBarrierAbortsOnAReportedFailure(t *testing.T) {
	// A generous deadline: if the abort works, almost none of it is used.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	b := newBarrierFixture(t, "run-fail")
	mustReportRPC(t, ctx, b, 0, 1, pie.ReportInput[uint64]{Local: 10})
	mustReportRPC(t, ctx, b, 0, 2, pie.ReportInput[uint64]{
		Failure: "cannot resolve owner of vertex 8"})

	start := time.Now()
	_, _, err := b.Settled(ctx, 0, 1, nil)
	if err == nil {
		t.Fatal("Settled succeeded despite partition 2 reporting a failure")
	}
	if !errors.Is(err, pie.ErrFragmentFailed) {
		t.Errorf("err = %v, want pie.ErrFragmentFailed", err)
	}
	if errors.Is(err, pie.ErrBarrierInvariant) {
		t.Errorf("err = %v, want a reported failure rather than an invariant violation — "+
			"the two send whoever reads this to different places", err)
	}
	if !strings.Contains(err.Error(), "partition 2") ||
		!strings.Contains(err.Error(), "cannot resolve owner of vertex 8") {
		t.Errorf("err = %v, want the failing partition and its reason", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Settled took %v to relay a failure it was told about; it waited for "+
			"the deadline instead of aborting", d)
	}
}

func newBarrierFixture(t *testing.T, runID string) *GRPCBarrier[uint64] {
	t.Helper()
	coord := NewPieServer(runID, 1, 2)
	return NewGRPCBarrier[uint64](runID, startBufconnPieServer(t, coord), pie.Uint64Codec{})
}

func mustReportRPC(t *testing.T, ctx context.Context, b *GRPCBarrier[uint64],
	step uint64, pid pie.PartitionID, in pie.ReportInput[uint64]) {
	t.Helper()
	if err := b.Report(ctx, step, pid, in); err != nil {
		t.Fatal(err)
	}
}

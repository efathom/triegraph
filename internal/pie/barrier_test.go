package pie

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Counts that already agree settle on the first poll, and Settled hands back
// every fragment's aggregate in partition order — the fold's input.
func TestInProcBarrierSettlesWhenCountsAgree(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	ctx := context.Background()

	// Partition 1 sent two and received one; partition 2 sent one and
	// received two. Totals agree, so delivery for this superstep is complete.
	if err := b.Report(ctx, 0, 1, ReportInput[int]{Sent: 2, Received: 1, Local: 10}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, ReportInput[int]{Sent: 1, Received: 2, Local: 20}); err != nil {
		t.Fatal(err)
	}

	got, terminate, err := b.Settled(ctx, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != 10 || got[1] != 20 {
		t.Fatalf("Settled = %v, want [10 20] — the aggregates in partition order", got)
	}
	// Counts agree but messages crossed and nobody reported converged, so
	// the run is not over.
	if terminate {
		t.Error("the barrier ended a run in which 3 messages crossed and no partition converged")
	}
}

// A mismatch is not a failure: the barrier waits and re-collects, because a
// message whose Send has returned may not yet be visible to the receiver's
// Received count. This is the loop the gRPC barrier depends on.
func TestInProcBarrierRecollectsUntilCountsAgree(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Partition 1 shipped one message; partition 2 has not seen it yet.
	if err := b.Report(ctx, 0, 1, ReportInput[int]{Sent: 1, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}
	if err := b.Report(ctx, 0, 2, ReportInput[int]{Sent: 0, Received: 0, Local: 20}); err != nil {
		t.Fatal(err)
	}

	settled := make(chan []int, 1)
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
		t.Fatalf("Settled returned %v while sent(1) > received(0); an early release "+
			"drops the messages still in flight and looks exactly like convergence", v)
	case err := <-failed:
		t.Fatalf("Settled failed on the first mismatch instead of re-collecting: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	// The delivery lands and partition 2 reports again. A report supersedes
	// the partition's previous one — that is what lets a re-collect make
	// progress rather than re-reading a stale snapshot forever.
	if err := b.Report(ctx, 0, 2, ReportInput[int]{Sent: 0, Received: 1, Local: 20}); err != nil {
		t.Fatal(err)
	}

	select {
	case v := <-settled:
		if len(v) != 2 || v[0] != 10 || v[1] != 20 {
			t.Fatalf("Settled = %v, want [10 20]", v)
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("Settled did not return after the corrected report landed")
	}
}

// A fragment that never reports is a stuck barrier. It must surface as the
// caller's deadline with the lagging partition named, not as a hang and not
// as a silent release.
func TestInProcBarrierDeadlineNamesTheLaggingPartition(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	if err := b.Report(ctx, 0, 1, ReportInput[int]{Sent: 0, Received: 0, Local: 10}); err != nil {
		t.Fatal(err)
	}

	_, _, err := b.Settled(ctx, 0, 1, nil)
	if err == nil {
		t.Fatal("Settled succeeded with partition 2 never having reported")
	}
	if !errors.Is(err, ErrBarrierInvariant) {
		t.Errorf("err = %v, want ErrBarrierInvariant", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want it to wrap context.DeadlineExceeded — the bound is a "+
			"deadline, not a retry count", err)
	}
	if !strings.Contains(err.Error(), "partition 2") {
		t.Errorf("err = %v, want the lagging partition named", err)
	}
}

// The gate is separate from settlement: AwaitRelease blocks until Release,
// and Release is idempotent.
func TestInProcBarrierAwaitReleaseBlocksUntilReleased(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	opened := make(chan error, 1)
	go func() { opened <- b.AwaitRelease(ctx, 7) }()

	select {
	case err := <-opened:
		t.Fatalf("AwaitRelease returned (%v) before Release", err)
	case <-time.After(50 * time.Millisecond):
	}

	b.Release(7)
	b.Release(7) // idempotent: a second Release must not panic on a closed channel

	select {
	case err := <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AwaitRelease did not return after Release")
	}
}

// A context that expires before Release must return, not hang.
func TestInProcBarrierAwaitReleaseHonoursTheDeadline(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := b.AwaitRelease(ctx, 3); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
}

// The run ends only when EVERY partition has converged. A fragment that has
// settled locally may still be about to receive residue from a neighbour, so
// ending on one verdict drops whatever that neighbour was still pushing —
// and looks exactly like a clean fixpoint.
func TestInProcBarrierTerminatesOnlyWhenEveryPartitionConverged(t *testing.T) {
	ctx := context.Background()

	// Nothing in flight, but partition 2 says it is still changing.
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	mustReport(t, b, 0, 1, ReportInput[int]{Local: 10, Converged: true})
	mustReport(t, b, 0, 2, ReportInput[int]{Local: 20, Converged: false})
	if _, terminate, err := b.Settled(ctx, 0, 1, nil); err != nil {
		t.Fatal(err)
	} else if terminate {
		t.Error("the barrier ended the run while partition 2 reported it had not converged")
	}

	// Both converged now, and nothing was sent: the run is over.
	b2 := NewInProcBarrier[int]([]PartitionID{1, 2})
	mustReport(t, b2, 0, 1, ReportInput[int]{Local: 10, Converged: true})
	mustReport(t, b2, 0, 2, ReportInput[int]{Local: 20, Converged: true})
	if _, terminate, err := b2.Settled(ctx, 0, 1, nil); err != nil {
		t.Fatal(err)
	} else if !terminate {
		t.Error("every partition converged with nothing in flight, and the barrier kept going")
	}
}

// Convergence is not enough on its own: messages in flight mean somebody is
// about to change, whatever they said a moment ago.
func TestInProcBarrierDoesNotTerminateWithMessagesInFlight(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	mustReport(t, b, 0, 1, ReportInput[int]{Sent: 1, Local: 10, Converged: true})
	mustReport(t, b, 0, 2, ReportInput[int]{Received: 1, Local: 20, Converged: true})

	_, terminate, err := b.Settled(context.Background(), 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if terminate {
		t.Error("the barrier ended the run with a message delivered but not yet consumed")
	}
}

// A fragment that reports a failure aborts the run for everyone, immediately.
// The alternative is that it simply stops reporting, and every other fragment
// waits out the caller's whole deadline to be told the wrong thing — that a
// partition was silent, rather than why.
func TestInProcBarrierAbortsOnAReportedFailure(t *testing.T) {
	b := NewInProcBarrier[int]([]PartitionID{1, 2})
	// A generous deadline: if the abort works, none of it is used.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mustReport(t, b, 0, 1, ReportInput[int]{Local: 10})
	// Partition 2 never reports counts at all — only that it cannot continue.
	mustReport(t, b, 0, 2, ReportInput[int]{Failure: "cannot resolve owner of vertex 8"})

	start := time.Now()
	_, _, err := b.Settled(ctx, 0, 1, nil)
	if err == nil {
		t.Fatal("Settled succeeded despite partition 2 reporting a failure")
	}
	if !errors.Is(err, ErrFragmentFailed) {
		t.Errorf("err = %v, want ErrFragmentFailed", err)
	}
	if errors.Is(err, ErrBarrierInvariant) {
		t.Errorf("err = %v, want a reported failure, not an invariant violation — "+
			"the two mean different things and only one of them names a cause", err)
	}
	if !strings.Contains(err.Error(), "partition 2") ||
		!strings.Contains(err.Error(), "cannot resolve owner of vertex 8") {
		t.Errorf("err = %v, want the failing partition and its reason", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Settled took %v to report a failure it was told about; it waited "+
			"for the deadline instead of aborting", d)
	}
}

func mustReport(t *testing.T, b *InProcBarrier[int], step uint64, pid PartitionID, in ReportInput[int]) {
	t.Helper()
	if err := b.Report(context.Background(), step, pid, in); err != nil {
		t.Fatal(err)
	}
}

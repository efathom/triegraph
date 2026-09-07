package pie

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// recollectInterval is how often a barrier re-examines the reports it holds
// while waiting for a superstep to settle.
//
// The bound on that wait is the CALLER'S deadline, never a retry count. A
// count makes the barrier's patience depend on how fast the network happens
// to be, so the same cluster fails or succeeds by accident; a deadline turns
// it into "how long is the caller willing to wait", which is a question the
// caller can answer and the implementer cannot.
const recollectInterval = 50 * time.Millisecond

// Barrier reports superstep completion and gates release. It is the seam that
// lets the coordinator live in a different process from the fragments: the
// Runtime drives this instead of reading Sent/Received off live Exchange
// handles, so a coordinator that holds no local exchange is representable.
//
// A is the algorithm's per-superstep aggregate. It is a type parameter rather
// than an opaque []byte for the reason internal/pie/codec.go already gives
// for Exchange: encoding is a property of the transport, not of the
// algorithm, so an implementation with no wire (InProcBarrier) demands no
// codec, and the one with a wire (server.GRPCBarrier) takes a Codec[A] at
// construction. On the wire the aggregate IS opaque bytes, exactly like
// PieMsg.payload.
type Barrier[A any] interface {
	// Report hands one fragment's counts, local aggregate and verdicts for a
	// superstep.
	//
	// A report is a SNAPSHOT, and repeatable: a later Report for the same
	// (step, partition) supersedes the earlier one. That is what lets a
	// re-collect make progress — under an Exchange that is asynchronous to
	// delivery a receiver's count rises after it has already reported, and a
	// barrier re-reading a frozen first report would wait forever.
	Report(ctx context.Context, step uint64, pid PartitionID, in ReportInput[A]) error
	// Settled blocks until every fragment has reported and sent == received,
	// re-collecting on mismatch. It returns the aggregates in partition
	// order, for the caller to Combine, and the coordinator's verdict on
	// whether the run is over.
	//
	// refresh re-takes THIS fragment's report, and the barrier calls it on
	// every re-collect. It is not an optimisation: a report is a snapshot,
	// and a waiting fragment's Received count rises the moment a neighbour
	// sends to it — which is precisely while it is blocked here. A barrier
	// re-collecting over the waiter's frozen first report can never settle
	// on the waiter's own arrival, so every superstep would cost a full poll
	// interval, and under an Exchange asynchronous to delivery it would not
	// settle at all. Passing nil means "do not refresh", which is right only
	// for a caller whose counts cannot change while it waits.
	//
	// terminate is the COORDINATOR's verdict, never one fragment's: a
	// fragment that has converged locally must keep going while a neighbour
	// is still pushing residue at it, which is why convergence is reported
	// rather than acted on.
	//
	// On ctx expiry it returns an error wrapping both ErrBarrierInvariant and
	// the context error, naming the lagging partition and its counts. A
	// failure reported by any fragment aborts here too, carrying that
	// fragment's message rather than a timeout.
	Settled(ctx context.Context, step uint64, pid PartitionID, refresh func() ReportInput[A]) (aggs []A, terminate bool, err error)
	// Release opens the gate for step; AwaitRelease returns once it is
	// called. Release is idempotent.
	Release(step uint64)
	AwaitRelease(ctx context.Context, step uint64) error
}

// ReportInput is one fragment's superstep report.
//
// A struct rather than five positional arguments because two of the five are
// bools and a string: `Report(ctx, step, pid, 3, 3, agg, true, "")` is a call
// nobody can read, and swapping the two counts is a mistake the compiler
// cannot catch.
type ReportInput[A any] struct {
	// Sent and Received are this fragment's counts for the superstep, read
	// from its Exchange. The barrier's whole correctness argument is the
	// comparison of the global totals.
	Sent, Received int
	// Local is the algorithm's per-fragment aggregate for this superstep.
	Local A
	// Converged is this fragment's verdict on the IncEval that produced the
	// messages for this superstep. False at superstep 0: no IncEval has run
	// yet, so there is nothing to have converged.
	Converged bool
	// Failure, when non-empty, aborts the whole run with this message.
	//
	// A fragment that cannot continue says so once rather than falling
	// silent. Silence surfaces as this partition's barrier deadline — the
	// right partition named for the wrong reason, and only after the caller
	// has spent its entire deadline finding out.
	Failure string
}

// InProcBarrier is the single-process Barrier: today's behaviour, behind the
// seam. Like InProc it is not a test double — fragments co-located on one
// node should not pay for a network barrier.
type InProcBarrier[A any] struct {
	// pids is the expected participant set, sorted. Settled needs it to tell
	// "everyone agrees" from "not everyone has spoken yet", and to name a
	// partition that never reported.
	pids []PartitionID

	mu sync.Mutex
	// steps is keyed by superstep, then by partition: the latest snapshot
	// each fragment reported.
	steps map[uint64]map[PartitionID]barrierReport[A]
	// gates holds one channel per superstep, closed by Release. done records
	// which supersteps have been released so Release stays idempotent — a
	// second close of the same channel panics.
	gates map[uint64]chan struct{}
	done  map[uint64]bool
	// changed is closed and replaced whenever a report actually CHANGES
	// something, so a waiter learns about it at once instead of on its next
	// poll tick.
	//
	// This matters because fragments report INDEPENDENTLY: each one reports
	// only itself and then waits, so the last report of a superstep is what
	// releases everybody, and polling for it costs a tick on every superstep
	// of every run. Measured on the existing suites, waiting for the tick
	// instead of the report took internal/pie/algo from 1.9s to 26s.
	changed chan struct{}
}

type barrierReport[A any] struct {
	sent      int
	received  int
	local     A
	converged bool
	failure   string
}

func NewInProcBarrier[A any](pids []PartitionID) *InProcBarrier[A] {
	sorted := slices.Clone(pids)
	slices.Sort(sorted)
	return &InProcBarrier[A]{
		pids:    sorted,
		steps:   map[uint64]map[PartitionID]barrierReport[A]{},
		gates:   map[uint64]chan struct{}{},
		done:    map[uint64]bool{},
		changed: make(chan struct{}),
	}
}

func (b *InProcBarrier[A]) Report(ctx context.Context, step uint64, pid PartitionID,
	in ReportInput[A]) error {
	// ctx is unused: recording a snapshot never blocks. It is in the
	// signature because the gRPC implementation's Report is an RPC.
	_ = ctx
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slices.Contains(b.pids, pid) {
		return fmt.Errorf("pie: barrier report from unregistered partition %d", pid)
	}
	b.recordLocked(step, pid, in)
	return nil
}

// recordLocked stores one report and wakes every waiter if it changed
// anything a waiter could act on.
//
// Only on a change, and that is what keeps two fragments from live-locking:
// each one refreshes its own report on every re-collect, so an unconditional
// signal would have each refresh wake the other, whose refresh wakes the
// first, forever. Once the counts stop moving the signals stop and the
// waiters fall back to the poll interval, which is where the deadline lives.
//
// Local is stored either way. It changes only alongside a new superstep's
// counts, and no waiter's decision depends on it — only the final fold does,
// and that reads whatever is stored.
//
// Callers hold b.mu.
func (b *InProcBarrier[A]) recordLocked(step uint64, pid PartitionID, in ReportInput[A]) {
	if b.steps[step] == nil {
		b.steps[step] = map[PartitionID]barrierReport[A]{}
	}
	prev, had := b.steps[step][pid]
	b.steps[step][pid] = barrierReport[A]{
		sent: in.Sent, received: in.Received, local: in.Local,
		converged: in.Converged, failure: in.Failure,
	}
	if had && prev.sent == in.Sent && prev.received == in.Received &&
		prev.converged == in.Converged && prev.failure == in.Failure {
		return
	}
	close(b.changed)
	b.changed = make(chan struct{})
}

func (b *InProcBarrier[A]) Settled(ctx context.Context, step uint64, pid PartitionID,
	refresh func() ReportInput[A]) ([]A, bool, error) {
	// The re-collect loop lives here rather than in the caller so that both
	// Barrier implementations share one policy. It exists even though
	// in-process delivery is synchronous — so that the gRPC barrier, where a
	// mismatch is routine rather than impossible, is not the first place this
	// loop ever runs.
	t := time.NewTicker(recollectInterval)
	defer t.Stop()
	for {
		// changed is read under the SAME lock as collect, so a report landing
		// between the two still wakes this waiter rather than being missed
		// until the next tick.
		b.mu.Lock()
		if refresh != nil {
			b.recordLocked(step, pid, refresh())
		}
		changed := b.changed
		out, done, ok, why, fail := b.collect(step)
		b.mu.Unlock()
		if fail != "" {
			// A reported failure aborts NOW, not at the deadline. Every other
			// fragment is blocked here, and telling them promptly is the
			// entire reason a fragment reports a failure instead of exiting.
			return nil, false, fmt.Errorf("pie: superstep %d: %w: %s",
				step, ErrFragmentFailed, fail)
		}
		if ok {
			return out, done, nil
		}
		select {
		case <-ctx.Done():
			return nil, false, fmt.Errorf("pie: superstep %d: %w: %s: %w",
				step, ErrBarrierInvariant, why, ctx.Err())
		case <-changed:
			// A report landed; re-collect now rather than waiting out the
			// tick. The ticker below stays as the bound: it is what the
			// re-collect policy is specified in, and it covers the case where
			// nothing new ever arrives.
		case <-t.C:
		}
	}
}

// collect reports whether this superstep has settled, whether the run is
// over, and if it has not settled, why — phrased so the caller's deadline
// error names something actionable. fail is the first reported fragment
// failure, checked before anything else.
//
// Callers hold b.mu.
func (b *InProcBarrier[A]) collect(step uint64) (aggs []A, terminate, ok bool, why, fail string) {
	reps := b.steps[step]

	// A failure is checked before completeness: a fragment that has already
	// said it cannot continue will never report again, so waiting for the
	// rest is waiting for a run that is over.
	for _, p := range b.pids {
		if r, has := reps[p]; has && r.failure != "" {
			return nil, false, false, "", fmt.Sprintf("partition %d: %s", p, r.failure)
		}
	}

	var silent []string
	for _, p := range b.pids {
		if _, has := reps[p]; !has {
			silent = append(silent, fmt.Sprintf("partition %d", p))
		}
	}
	if len(silent) > 0 {
		return nil, false, false, "no report from " + strings.Join(silent, ", "), ""
	}

	var sent, received int
	converged := true
	out := make([]A, 0, len(b.pids))
	counts := make([]string, 0, len(b.pids))
	for _, p := range b.pids {
		r := reps[p]
		sent += r.sent
		received += r.received
		if !r.converged {
			converged = false
		}
		out = append(out, r.local)
		counts = append(counts, fmt.Sprintf("partition %d sent %d received %d", p, r.sent, r.received))
	}
	if sent != received {
		// Which partition is behind cannot be attributed from counts alone —
		// a report says what a fragment sent and what it received, never who
		// owed it what — so every partition's counts go in the message rather
		// than a guess at one.
		return nil, false, false,
			fmt.Sprintf("sent %d != received %d: %s", sent, received, strings.Join(counts, "; ")), ""
	}

	// The run is over only when delivery is complete, nothing was sent for
	// this superstep, and EVERY partition converged. All three are needed:
	// convergence alone trusts each fragment's local verdict while a
	// neighbour may still be pushing at it, and an empty superstep alone
	// says nothing about whether anyone is still changing.
	return out, sent == 0 && converged, true, "", ""
}

func (b *InProcBarrier[A]) Release(step uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done[step] {
		return
	}
	b.done[step] = true
	close(b.gateLocked(step))
}

func (b *InProcBarrier[A]) AwaitRelease(ctx context.Context, step uint64) error {
	b.mu.Lock()
	g := b.gateLocked(step)
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return fmt.Errorf("pie: waiting for superstep %d to be released: %w", step, ctx.Err())
	case <-g:
		return nil
	}
}

// gateLocked returns the step's gate channel, creating it on first use.
// Callers hold b.mu.
func (b *InProcBarrier[A]) gateLocked(step uint64) chan struct{} {
	g, ok := b.gates[step]
	if !ok {
		g = make(chan struct{})
		b.gates[step] = g
	}
	return g
}

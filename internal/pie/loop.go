package pie

import (
	"context"
	"fmt"
)

// FragmentLoop runs one partition's side of a PIE run to completion.
//
// This is where a superstep's work happens, and the whole point is that it
// does not have to happen where the coordinator is. The loop owns one
// fragment's State for the run's life, drives its own Exchange, reports its
// own counts to the Barrier and blocks there until the run advances. A
// coordinator that holds no fragment can still drive the run, because the
// only thing it contributes is the barrier's verdict.
//
// In-process, Runtime builds one of these per fragment and runs them
// concurrently, which is the same code the distributed path runs — one loop
// per node instead of N loops in one process. There is deliberately no second
// implementation of the superstep body.
type FragmentLoop[S, A any] struct {
	alg  Algorithm[S, A]
	frag FragmentView
	ex   Exchange[S]
	bar  Barrier[A]
	opts Options
	// gate opens the Exchange's own delivery gate for a superstep, if it has
	// one. InProc does (Recv blocks until it opens); GRPCExchange does not,
	// because a delivered batch is already in the receiver's inbox. nil is
	// the "no gate" case and is ordinary, not a missing dependency.
	gate func(uint64)

	values     map[uint64]S
	messages   int
	supersteps uint64
}

func NewFragmentLoop[S, A any](alg Algorithm[S, A], frag FragmentView,
	ex Exchange[S], bar Barrier[A], opts Options, gate func(uint64)) *FragmentLoop[S, A] {
	return &FragmentLoop[S, A]{
		alg: alg, frag: frag, ex: ex, bar: bar, opts: opts.withDefaults(), gate: gate,
	}
}

// Values is this fragment's final State.Value. Valid only after Run returns
// nil; a failed run has no answer, only an error.
func (l *FragmentLoop[S, A]) Values() map[uint64]S { return l.values }

// Messages is this fragment's boundary volume.
func (l *FragmentLoop[S, A]) Messages() int { return l.messages }

// Supersteps is how many IncEval rounds this fragment ran after PEval.
func (l *FragmentLoop[S, A]) Supersteps() uint64 { return l.supersteps }

// Run drives PEval, then IncEval to a fixpoint, reporting at every superstep
// and stopping when the barrier says the run is over.
//
// It stops on the BARRIER's verdict, never on its own: a fragment that has
// converged locally may still be about to receive residue from a neighbour,
// and one that stopped on its own verdict would drop it and leave an answer
// that looks like a clean fixpoint.
func (l *FragmentLoop[S, A]) Run(ctx context.Context) error {
	pid := l.frag.Partition()

	st, a := l.alg.PEval(ctx, l.frag)
	// Check before Send: a fragment that failed to resolve an owner during
	// PEval must never ship the partial message set it produced anyway —
	// see FragmentView.Err.
	if err := l.frag.Err(); err != nil {
		return l.fail(ctx, 0, fmt.Errorf("pie: partition %d: %w", pid, err))
	}
	if err := l.ex.Send(ctx, 0, st.Out); err != nil {
		return l.fail(ctx, 0, err)
	}
	l.messages += len(st.Out)
	st.Out = nil

	// converged is this fragment's verdict on the IncEval that produced the
	// messages for the superstep about to be reported. False here: no
	// IncEval has run, so there is nothing to have converged.
	converged := false

	for step := uint64(0); ; step++ {
		aggs, terminate, err := l.barrier(ctx, step, a, converged)
		if err != nil {
			return err
		}
		l.bar.Release(step)
		if err := l.bar.AwaitRelease(ctx, step); err != nil {
			return err
		}
		if l.gate != nil {
			l.gate(step)
		}
		if terminate {
			l.values = st.Value
			return nil
		}

		if step >= l.opts.MaxSupersteps {
			return fmt.Errorf("%w after %d supersteps", ErrNoFixpoint, step)
		}

		// Every fragment folds the same slice in the same order and gets the
		// same global value. That is safe because Combine is required to be
		// associative and the barrier fixes the partition order — folding in
		// N places rather than one is what lets a fragment advance without
		// asking the coordinator for anything but the release.
		global := l.alg.Combine(aggs)

		msgs, err := l.ex.Recv(ctx, step)
		if err != nil {
			return l.fail(ctx, step, err)
		}
		var done bool
		st, a, done = l.alg.IncEval(ctx, l.frag, st, msgs, global)
		converged = done
		// Check before Send, for the same reason as after PEval.
		if err := l.frag.Err(); err != nil {
			return l.fail(ctx, step, fmt.Errorf("pie: partition %d: %w", pid, err))
		}
		if err := l.ex.Send(ctx, step+1, st.Out); err != nil {
			return l.fail(ctx, step, err)
		}
		l.messages += len(st.Out)
		st.Out = nil // consumed: a stale Out would be resent next superstep
		l.supersteps = step + 1
	}
}

// fail reports this fragment's failure to the barrier and returns err.
//
// Reporting is not politeness. Every other fragment is blocked in the
// barrier, and a fragment that simply returned would leave them there until
// the caller's deadline expired — at which point they would be told that this
// partition was silent, which names the right partition for the wrong reason
// and costs the whole deadline to learn. The report turns that into an
// immediate abort carrying the actual cause.
//
// A failure to report the failure is swallowed: err is what the caller needs,
// and replacing a real cause with "could not tell anyone about it" would be a
// strictly worse error. The others still fail, on the deadline, as they would
// have anyway.
func (l *FragmentLoop[S, A]) fail(ctx context.Context, step uint64, err error) error {
	_ = l.bar.Report(ctx, step, l.frag.Partition(), ReportInput[A]{Failure: err.Error()})
	return err
}

// barrier reports this fragment's counts for one superstep and waits for the
// run to advance.
//
// The snapshot function is handed to the barrier rather than a single value,
// because a report is a SNAPSHOT and this fragment's Received count rises the
// moment a neighbour sends to it — which is exactly while it is blocked here.
// The barrier re-takes it on every re-collect. Reporting once and waiting on
// a frozen count means the barrier can never settle on this fragment's own
// arrival, so every superstep costs a full poll interval; measured on the
// PageRank fixtures that was 44ms of a 50ms interval on every one of 55
// supersteps.
func (l *FragmentLoop[S, A]) barrier(ctx context.Context, step uint64, local A, converged bool) ([]A, bool, error) {
	pid := l.frag.Partition()
	snapshot := func() ReportInput[A] {
		return ReportInput[A]{
			// Counts come from the Exchange, never from a tally this loop
			// keeps. A fragment counting its own sends would report what it
			// believes it sent rather than what the exchange accepted, and
			// the comparison of those two numbers is the barrier's entire
			// correctness argument.
			Sent: l.ex.Sent(step), Received: l.ex.Received(step),
			Local: local, Converged: converged,
		}
	}
	if err := l.bar.Report(ctx, step, pid, snapshot()); err != nil {
		return nil, false, fmt.Errorf("pie: superstep %d: reporting partition %d: %w", step, pid, err)
	}
	return l.bar.Settled(ctx, step, pid, snapshot)
}

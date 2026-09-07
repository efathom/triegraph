package pie

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrNoFixpoint means the run hit its superstep cap without converging.
var ErrNoFixpoint = errors.New("pie: no fixpoint within the superstep cap")

// ErrBarrierInvariant means a superstep never settled: either some fragment
// never reported, or the global sent/received comparison still disagreed when
// the caller's deadline expired.
//
// It is a DEADLINE, not a first-poll failure. Once reports travel over a
// network a fragment can report its counts before another fragment's delivery
// to it has landed, so a mismatch is routine and the barrier re-collects;
// what is not routine is a mismatch that outlives the caller's patience. An
// error from Settled therefore always wraps the context error as well, and
// names the partition that was lagging.
var ErrBarrierInvariant = errors.New("pie: barrier invariant violated: sent/received counts disagree")

type Options struct {
	// MaxSupersteps bounds a run. An algorithm that does not converge must
	// fail loudly rather than spin: 0 means 100.
	MaxSupersteps uint64
}

func (o Options) withDefaults() Options {
	if o.MaxSupersteps == 0 {
		o.MaxSupersteps = 100
	}
	return o
}

// Result is one run's answer plus the numbers worth watching.
type Result[S any] struct {
	Values map[uint64]S
	// Supersteps is how many IncEval rounds ran after PEval.
	Supersteps uint64
	// Messages is total boundary volume. PIE's efficiency claim rests on
	// this staying small relative to edge count, and on this storage model
	// the cut fraction is ~0.40, so it is reported rather than assumed.
	Messages int
}

// Runtime is the coordinator: it owns superstep barriers, convergence, and
// Assemble. Boundary messages never pass through it.
//
// The control plane is a Barrier, not a set of live Exchange handles. Run no
// longer reads ex(pid).Sent/Received to decide that a superstep is complete;
// it reports those counts to the Barrier and waits for the Barrier to say the
// superstep settled. InProcBarrier keeps today's single-process behaviour;
// server.GRPCBarrier puts the coordinator in another process. That is the
// whole point of the seam: the barrier decision no longer requires the
// coordinator to be co-located with every fragment.
//
// Failure model, so nobody assumes durability that is not here: a coordinator
// crash fails its run and there is no resumption. That is acceptable because a
// PIE run is a read, not a mutation — nothing is left half-applied — and the
// caller retries.
type Runtime[S, A any] struct {
	opts Options
	bar  Barrier[A]
}

func NewRuntime[S, A any](opts Options, bar Barrier[A]) *Runtime[S, A] {
	return &Runtime[S, A]{opts: opts.withDefaults(), bar: bar}
}

// Run drives PEval, then IncEval to a fixpoint, then Assemble.
//
// ex and release are taken as functions rather than a concrete *InProc so
// this loop depends only on the Exchange interface: a later gRPC exchange
// plugs in here unchanged, and the two must agree on this same coordinator.
//
// ctx bounds the barrier: a fragment that stops reporting surfaces as ctx's
// deadline wrapped in ErrBarrierInvariant, with the partition named, rather
// than as a hang. A caller that passes context.Background() is asking to wait
// forever for a stuck fragment.
func (r *Runtime[S, A]) Run(ctx context.Context, alg Algorithm[S, A], frags []FragmentView,
	ex func(PartitionID) Exchange[S], release func(uint64)) (Result[S], error) {
	states := make([]State[S], len(frags))
	locals := make([]A, len(frags))
	res := Result[S]{}

	// Superstep 0: PEval, then ship whatever each fragment produced. Out
	// must be cleared once sent: IncEval returns the same State by value
	// when nothing changed (see MaxID.IncEval), so a stale Out would be
	// resent — and double-counted in res.Messages — at the next superstep.
	for i, f := range frags {
		st, a := alg.PEval(ctx, f)
		// Check before Send: a fragment that failed to resolve an owner
		// during PEval must never ship the partial message set it produced
		// anyway — see FragmentView.Err.
		if err := f.Err(); err != nil {
			return Result[S]{}, fmt.Errorf("pie: partition %d: %w", f.Partition(), err)
		}
		if err := ex(f.Partition()).Send(ctx, 0, st.Out); err != nil {
			return Result[S]{}, err
		}
		res.Messages += len(st.Out)
		st.Out = nil
		states[i] = st
		locals[i] = a
	}
	// locals now holds the PEval round's aggregates. The step-0 barrier below
	// reports them and hands them back for the fold, which is exactly what
	// seeds IncEval's first call: no IncEval has run yet to change locals.
	var global A

	for step := uint64(0); ; step++ {
		reported, err := r.barrier(ctx, ex, frags, locals, step)
		if err != nil {
			return Result[S]{}, err
		}
		r.bar.Release(step)
		if err := r.bar.AwaitRelease(ctx, step); err != nil {
			return Result[S]{}, err
		}
		release(step)

		if step >= r.opts.MaxSupersteps {
			return Result[S]{}, fmt.Errorf("%w after %d supersteps", ErrNoFixpoint, step)
		}

		// Fold once per superstep, after the barrier releases and before the
		// IncEval loop, so every fragment in this superstep sees the same
		// global value — the barrier that already exists is the only
		// synchronisation point where every fragment has reported.
		global = alg.Combine(reported)

		converged := true
		// sent counts what this superstep hands to step+1. It replaces the
		// old inFlight() poll of every Exchange: Send increments a
		// partition's counter by exactly len(msgs), so this sum IS the
		// global sent count for step+1, and it is known without asking the
		// exchanges — which a coordinator in another process could not do.
		sent := 0
		for i, f := range frags {
			msgs, err := ex(f.Partition()).Recv(ctx, step)
			if err != nil {
				return Result[S]{}, err
			}
			st, a, done := alg.IncEval(ctx, f, states[i], msgs, global)
			if !done {
				converged = false
			}
			// Check before Send: a fragment that failed to resolve an
			// owner during IncEval must never ship the partial message set
			// it produced anyway — see FragmentView.Err.
			if err := f.Err(); err != nil {
				return Result[S]{}, fmt.Errorf("pie: partition %d: %w", f.Partition(), err)
			}
			if err := ex(f.Partition()).Send(ctx, step+1, st.Out); err != nil {
				return Result[S]{}, err
			}
			res.Messages += len(st.Out)
			sent += len(st.Out)
			st.Out = nil // consumed: a stale Out would be resent next superstep
			states[i] = st
			locals[i] = a
		}

		res.Supersteps = step + 1
		// Terminate only on converged AND nothing sent for step+1 AND the
		// step+1 barrier settling. Convergence alone trusts the fragments'
		// own verdicts: a fragment that settles while a neighbour is still
		// pushing residue at it would end the run and drop that residue.
		//
		// The step+1 barrier is driven for real rather than assumed. Nothing
		// was sent, so it settles as soon as every fragment reports — but
		// running it is what makes "every superstep passes through the
		// barrier" true, including the last one, which is the property the
		// distributed coordinator has to preserve.
		if converged && sent == 0 {
			if _, err := r.barrier(ctx, ex, frags, locals, step+1); err != nil {
				return Result[S]{}, err
			}
			r.bar.Release(step + 1)
			release(step + 1)
			res.Values = alg.Assemble(states)
			return res, nil
		}
	}
}

// barrier reports every fragment's counts for one superstep and waits for the
// Barrier to settle.
//
// The first reporting round is synchronous; a goroutine then RE-REPORTS every
// recollectInterval until Settled returns. The refresh is not belt-and-braces:
// a report is a snapshot, and under an Exchange that is asynchronous to
// delivery a receiver's Received count rises after it has already reported. A
// barrier re-collecting over frozen reports would re-read the same mismatch
// until the deadline and fail a run that was about to succeed. In a genuinely
// distributed run this loop is what each fragment's own barrier client does;
// here the coordinator drives every fragment, so it does it on their behalf.
func (r *Runtime[S, A]) barrier(ctx context.Context, ex func(PartitionID) Exchange[S],
	frags []FragmentView, locals []A, step uint64) ([]A, error) {
	if err := r.reportAll(ctx, ex, frags, locals, step); err != nil {
		return nil, err
	}

	// bctx bounds the refresher AND the wait, so a failed refresh cancels
	// Settled instead of leaving it to block until the caller's deadline —
	// which, for a caller passing context.Background(), is forever.
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu        sync.Mutex
		reportErr error
		refreshed = make(chan struct{})
	)
	go func() {
		defer close(refreshed)
		t := time.NewTicker(recollectInterval)
		defer t.Stop()
		for {
			select {
			case <-bctx.Done():
				return
			case <-t.C:
			}
			if err := r.reportAll(bctx, ex, frags, locals, step); err != nil {
				mu.Lock()
				reportErr = err
				mu.Unlock()
				cancel()
				return
			}
		}
	}()

	out, err := r.bar.Settled(bctx, step)
	cancel()
	<-refreshed

	if err == nil {
		// The superstep settled. A refresh that was in flight when cancel()
		// fired will have failed with context.Canceled; that is this
		// function shutting its own goroutine down, not a barrier failure,
		// and reporting it would fail every run that succeeds.
		return out, nil
	}

	mu.Lock()
	rerr := reportErr
	mu.Unlock()
	if rerr != nil {
		// Prefer the refresh failure: when it is what cancelled bctx, err is
		// only the resulting context.Canceled and says nothing useful.
		return nil, rerr
	}
	return nil, err
}

func (r *Runtime[S, A]) reportAll(ctx context.Context, ex func(PartitionID) Exchange[S],
	frags []FragmentView, locals []A, step uint64) error {
	for i, f := range frags {
		pid := f.Partition()
		x := ex(pid)
		if err := r.bar.Report(ctx, step, pid, x.Sent(step), x.Received(step), locals[i]); err != nil {
			return fmt.Errorf("pie: superstep %d: reporting partition %d: %w", step, pid, err)
		}
	}
	return nil
}

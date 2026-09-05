package pie

import (
	"context"
	"errors"
	"fmt"
)

// ErrNoFixpoint means the run hit its superstep cap without converging.
var ErrNoFixpoint = errors.New("pie: no fixpoint within the superstep cap")

// ErrBarrierInvariant means settled's sent/received comparison disagreed
// after every Exchange in this run reported delivery complete. Given the
// synchronous-delivery precondition documented on settled, that should be
// unreachable; it firing means an Exchange implementation violated that
// precondition, not that messages are merely still in flight, so it is
// reported as a hard failure rather than something a caller retries.
var ErrBarrierInvariant = errors.New("pie: barrier invariant violated: sent/received counts disagree after synchronous delivery")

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
// The control plane is in-process only, today. settled and inFlight call
// ex(pid).Sent/Received directly on Go Exchange values — for GRPCExchange
// that means reading a counter on the object and a local map on
// *PieServer, which requires the Runtime to hold live handles into every
// fragment's exchange, i.e. to be co-located with all of them.
// proto/pie.proto defines only Deliver; there is no barrier-report or
// release RPC. So a genuinely multi-node run — one where the coordinator
// is a process separate from every fragment's node — is not yet possible
// with what this milestone defines. That is an intentional boundary, not
// an oversight: the run driver that would distribute this (barrier-report
// and release RPCs included) is a later milestone — M3-3 shipped the
// built-in algorithms, not the driver.
type Runtime[S, A any] struct{ opts Options }

func NewRuntime[S, A any](opts Options) *Runtime[S, A] {
	return &Runtime[S, A]{opts: opts.withDefaults()}
}

// Run drives PEval, then IncEval to a fixpoint, then Assemble.
//
// ex and release are taken as functions rather than a concrete *InProc so
// this loop depends only on the Exchange interface: a later gRPC exchange
// plugs in here unchanged, and the two must agree on this same coordinator.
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
	// locals now holds the PEval round's aggregates. Folding it below, before
	// step 0's IncEval loop runs, is exactly what seeds IncEval's first call:
	// no IncEval has run yet to change locals, so the fold below yields the
	// PEval aggregates' Combine.
	var global A

	for step := uint64(0); ; step++ {
		if !r.settled(ex, frags, step) {
			return Result[S]{}, fmt.Errorf("pie: superstep %d: %w", step, ErrBarrierInvariant)
		}
		release(step)

		if step >= r.opts.MaxSupersteps {
			return Result[S]{}, fmt.Errorf("%w after %d supersteps", ErrNoFixpoint, step)
		}

		// Fold once per superstep, after the barrier releases and before the
		// IncEval loop, so every fragment in this superstep sees the same
		// global value — the barrier that already exists is the only
		// synchronisation point where every fragment has reported.
		global = alg.Combine(locals)

		converged := true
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
			st.Out = nil // consumed: a stale Out would be resent next superstep
			states[i] = st
			locals[i] = a
		}

		res.Supersteps = step + 1
		// Terminate only on converged AND no messages sent for step+1 AND
		// the step+1 barrier settled (sent == received). inFlight == 0
		// alone trusts the senders' counters: under an async Exchange a
		// sent batch may not yet be visible to Received, so assembling on
		// inFlight alone can return while a delivery is still outstanding
		// and drop its vertices' final updates. Requiring settled() closes
		// that window; with today's synchronous exchanges settled is
		// already true whenever inFlight is 0, so this changes nothing
		// observable there (Messages == 3 still holds).
		if converged && r.inFlight(ex, frags, step+1) == 0 && r.settled(ex, frags, step+1) {
			release(step + 1)
			res.Values = alg.Assemble(states)
			return res, nil
		}
	}
}

// settled reports whether every message sent for this superstep has landed.
// The counts are monotonic within a superstep, so comparing the totals is a
// complete answer — no vector clocks, no acknowledgement storms — but only
// under a precondition this function does not check: both Send
// implementations in this codebase are synchronous to delivery.
// inprocSide.Send appends to the destination's inbox under the shared lock
// before returning; GRPCExchange.Send blocks on every Deliver call — which
// the receiver has fully applied before responding — before incrementing
// its own sent counter. So by the time any Send call returns, its messages
// are already reflected in Received on the far side; sent and received can
// only ever be observed equal or with received lagging by messages whose
// Send call has not yet returned, never the other way round, and a single
// poll after every fragment's superstep work is done is a complete answer.
//
// The design's re-collect loop ("if sent > received, wait and re-collect")
// describes what an asynchronous or streaming Exchange would need instead:
// one where Send can return before the message is visible to Received. Both
// exchanges here are synchronous, so that loop would never iterate — it
// would be dead code kept only to satisfy the document, not the
// implementation. If a future Exchange relaxes synchronous delivery, this
// function is exactly where the re-collect loop has to be added back.
func (r *Runtime[S, A]) settled(ex func(PartitionID) Exchange[S], frags []FragmentView, step uint64) bool {
	var sent, received int
	for _, f := range frags {
		sent += ex(f.Partition()).Sent(step)
		received += ex(f.Partition()).Received(step)
	}
	return sent == received
}

func (r *Runtime[S, A]) inFlight(ex func(PartitionID) Exchange[S], frags []FragmentView, step uint64) int {
	var n int
	for _, f := range frags {
		n += ex(f.Partition()).Sent(step)
	}
	return n
}

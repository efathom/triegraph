package pie

import (
	"context"
	"errors"
	"fmt"
)

// ErrNoFixpoint means the run hit its superstep cap without converging.
var ErrNoFixpoint = errors.New("pie: no fixpoint within the superstep cap")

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
type Result struct {
	Values map[uint64]uint64
	// Supersteps is how many IncEval rounds ran after PEval.
	Supersteps uint64
	// Messages is total boundary volume. PIE's efficiency claim rests on
	// this staying small relative to edge count, and on this storage model
	// the cut fraction is ~0.40, so it is reported rather than assumed.
	Messages int
}

// Runtime is the coordinator: it owns superstep barriers, convergence, and
// Assemble. Boundary messages never pass through it.
type Runtime struct{ opts Options }

func NewRuntime(opts Options) *Runtime { return &Runtime{opts: opts.withDefaults()} }

// Run drives PEval, then IncEval to a fixpoint, then Assemble.
//
// ex and release are taken as functions rather than a concrete *InProc so
// this loop depends only on the Exchange interface: a later gRPC exchange
// plugs in here unchanged, and the two must agree on this same coordinator.
func (r *Runtime) Run(ctx context.Context, alg Algorithm, frags []FragmentView,
	ex func(PartitionID) Exchange, release func(uint64)) (Result, error) {
	states := make([]State, len(frags))
	res := Result{}

	// Superstep 0: PEval, then ship whatever each fragment produced. Out
	// must be cleared once sent: IncEval returns the same State by value
	// when nothing changed (see MaxID.IncEval), so a stale Out would be
	// resent — and double-counted in res.Messages — at the next superstep.
	for i, f := range frags {
		st := alg.PEval(ctx, f)
		if err := ex(f.Partition()).Send(ctx, 0, st.Out); err != nil {
			return Result{}, err
		}
		res.Messages += len(st.Out)
		st.Out = nil
		states[i] = st
	}

	for step := uint64(0); ; step++ {
		if !r.settled(ex, frags, step) {
			return Result{}, fmt.Errorf("pie: superstep %d: messages still in flight", step)
		}
		release(step)

		if step >= r.opts.MaxSupersteps {
			return Result{}, fmt.Errorf("%w after %d supersteps", ErrNoFixpoint, step)
		}

		converged := true
		for i, f := range frags {
			msgs, err := ex(f.Partition()).Recv(ctx, step)
			if err != nil {
				return Result{}, err
			}
			st, done := alg.IncEval(ctx, f, states[i], msgs)
			if !done {
				converged = false
			}
			if err := ex(f.Partition()).Send(ctx, step+1, st.Out); err != nil {
				return Result{}, err
			}
			res.Messages += len(st.Out)
			st.Out = nil // consumed: a stale Out would be resent next superstep
			states[i] = st
		}

		res.Supersteps = step + 1
		if converged && r.inFlight(ex, frags, step+1) == 0 {
			release(step + 1)
			res.Values = alg.Assemble(states)
			return res, nil
		}
	}
}

// settled reports whether every message sent for this superstep has landed.
// The counts are monotonic within a superstep, so comparing the totals is a
// complete answer — no vector clocks, no acknowledgement storms.
func (r *Runtime) settled(ex func(PartitionID) Exchange, frags []FragmentView, step uint64) bool {
	var sent, received int
	for _, f := range frags {
		sent += ex(f.Partition()).Sent(step)
		received += ex(f.Partition()).Received(step)
	}
	return sent == received
}

func (r *Runtime) inFlight(ex func(PartitionID) Exchange, frags []FragmentView, step uint64) int {
	var n int
	for _, f := range frags {
		n += ex(f.Partition()).Sent(step)
	}
	return n
}

package pie

import (
	"context"
	"errors"
	"sync"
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

// ErrFragmentFailed means a fragment reported that it cannot continue, and
// the barrier aborted the run for everyone rather than letting the others
// wait out their deadline on a run that is already over.
//
// It is distinct from ErrBarrierInvariant on purpose. An invariant violation
// is "somebody stopped talking and we do not know why"; this is "somebody
// told us why", and the message carries their reason.
var ErrFragmentFailed = errors.New("pie: fragment failed")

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

// Run drives one PIE run over the given fragments and returns its answer.
//
// It is a DRIVER, not the superstep loop: it builds one FragmentLoop per
// fragment and runs them concurrently, and every fragment's work happens
// inside its own loop. That is the same code the distributed path runs — one
// loop per node instead of N loops in one process — so there is exactly one
// implementation of a superstep and no in-process variant to drift from it.
//
// ex and release are taken as functions rather than a concrete *InProc so
// this depends only on the Exchange interface. ex is called ONCE per
// partition, not per superstep: a partition's Sent count lives on its
// Exchange value, so an ex that built a fresh one per call would report zero
// forever.
//
// ctx bounds the barrier: a fragment that stops reporting surfaces as ctx's
// deadline wrapped in ErrBarrierInvariant, with the partition named, rather
// than as a hang. A caller that passes context.Background() is asking to wait
// forever for a stuck fragment.
func (r *Runtime[S, A]) Run(ctx context.Context, alg Algorithm[S, A], frags []FragmentView,
	ex func(PartitionID) Exchange[S], release func(uint64)) (Result[S], error) {

	// One derived context for every loop, cancelled the moment any of them
	// fails. A failing loop also REPORTS its failure, which is what carries
	// the reason to the others; this cancellation is the backstop for the
	// case where it could not — a loop that returned without reporting would
	// otherwise leave its neighbours blocked in the barrier until the
	// caller's deadline, and with context.Background() that is forever.
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()

	loops := make([]*FragmentLoop[S, A], len(frags))
	for i, f := range frags {
		loops[i] = NewFragmentLoop(alg, f, ex(f.Partition()), r.bar, r.opts, release)
	}

	errs := make([]error, len(loops))
	var wg sync.WaitGroup
	for i := range loops {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := loops[i].Run(rctx); err != nil {
				errs[i] = err
				cancel()
			}
		}(i)
	}
	wg.Wait()

	// First error in fragment order, so the same failure reports the same
	// way run to run rather than depending on which goroutine lost the race.
	for _, err := range errs {
		if err != nil {
			return Result[S]{}, err
		}
	}

	res := Result[S]{}
	states := make([]State[S], len(loops))
	for i, l := range loops {
		states[i] = State[S]{Value: l.Values()}
		res.Messages += l.Messages()
		// Every loop passes the same barriers, so their superstep counts
		// agree; taking the max rather than loops[0] keeps that an assertion
		// about the answer instead of an assumption about the loops.
		if n := l.Supersteps(); n > res.Supersteps {
			res.Supersteps = n
		}
	}
	res.Values = alg.Assemble(states)
	return res, nil
}

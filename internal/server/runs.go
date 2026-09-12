package server

import (
	"context"
	"fmt"
	"sync"
	"time"

	"triegraph/internal/pie"
)

// defaultRunIdleTimeout is how long a run may go untouched before this node
// retires it.
//
// A coordinator crash fails its run and there is no resumption — a PIE run is
// a read, so nothing is left half-applied and the caller retries. But nothing
// tells the FRAGMENTS that. Without a reaper they hold their State, their
// arena pins and their fragment views for the life of the process, which
// turns one crashed query into a permanent leak.
const defaultRunIdleTimeout = 10 * time.Minute

// Runner is the type-erased fragment side of one run: one partition's
// superstep loop, with its value type already encoded away.
//
// Erased because a node is told to run "triegraph.pagerank" by name and
// cannot name pie.Algorithm[float64, PRAgg] at that point. Values hands back
// encoded bytes for the same reason the wire carries PieMsg.payload
// opaquely — nothing between the algorithm and its caller needs to know S.
type Runner interface {
	Run(ctx context.Context) error
	Values() (vertices []uint64, values [][]byte)
	// TopK returns this fragment's best k values, ascending by vertex.
	//
	// Ranking lives here rather than in the Collect handler because this is
	// the only place that knows the algorithm's value type; the wire carries
	// opaque bytes and must keep doing so. k <= 0 means everything.
	TopK(k int, desc bool) (vertices []uint64, values [][]byte)
	Messages() int
	Supersteps() uint64
}

// RunsOptions configures a node's run registry.
type RunsOptions struct {
	// IdleTimeout is how long a run may go untouched before Reap retires it.
	// 0 takes defaultRunIdleTimeout.
	IdleTimeout time.Duration
	// Now is the clock, so the reaper's test does not have to sleep. nil
	// takes time.Now.
	Now func() time.Time
}

// Runs is one node's live PIE runs, keyed by run id.
//
// It exists because PieServer serves exactly ONE run: its runID is fixed at
// construction and Deliver refuses a foreign one. That is not a limitation to
// route around — it is what makes the (run_id, superstep, src_partition)
// dedup key unique — so a node hosting several runs gets several servers, and
// this is the multiplexer in front of them.
type Runs struct {
	opts RunsOptions

	mu   sync.Mutex
	runs map[string]*liveRun
}

type liveRun struct {
	srv     *PieServer
	runners map[pie.PartitionID]Runner
	cancel  context.CancelFunc
	// done closes when every runner has returned.
	done chan struct{}
	// err is the first runner failure, sticky and first-error-wins, matching
	// internal/server/fragment.go. Guarded by Runs.mu.
	err error
	// touched is when this run last heard from its coordinator.
	touched time.Time
}

func NewRuns(opts RunsOptions) *Runs {
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = defaultRunIdleTimeout
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Runs{opts: opts, runs: map[string]*liveRun{}}
}

// Start registers a run on this node and launches its fragment loops.
//
// participants, when non-empty, makes this node the run's barrier
// coordinator; a node that only hosts fragments passes nil and its PieServer
// refuses to settle a barrier, which is what turns a wiring mistake into an
// error instead of a run that waits out its deadline.
//
// build is called with the run's PieServer because the fragment loops need it
// — a GRPCExchange reads its own inbox from the local server — and it does
// not exist until Start creates it. Its error is returned and nothing is
// registered, so a failed Start leaves no half-built run behind.
//
// The fragment loops run under a context Start roots at Background, not at
// any caller's context, and that is deliberate: a run outlives the RPC that
// starts it (supersteps arrive over later RPCs), so deriving from the Start
// call's context would cancel the fragments when the starting RPC returns.
// Ownership is explicit instead — End retires a run, and the idle-timeout
// reaper bounds what a coordinator that never calls End can leak.
func (r *Runs) Start(runID string, participants []pie.PartitionID,
	build func(*PieServer) (map[pie.PartitionID]Runner, error)) error {

	r.mu.Lock()
	if _, ok := r.runs[runID]; ok {
		r.mu.Unlock()
		return fmt.Errorf("pie: run %q is already running on this node", runID)
	}
	r.mu.Unlock()

	srv := NewPieServer(runID, participants...)
	runners, err := build(srv)
	if err != nil {
		return fmt.Errorf("pie: run %q: %w", runID, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	run := &liveRun{
		srv: srv, runners: runners, cancel: cancel,
		done: make(chan struct{}), touched: r.opts.Now(),
	}

	r.mu.Lock()
	if _, ok := r.runs[runID]; ok {
		// Lost a race with another Start for the same id. Cancel what was
		// built rather than leaving orphaned loops running against a server
		// nothing will ever read.
		r.mu.Unlock()
		cancel()
		return fmt.Errorf("pie: run %q is already running on this node", runID)
	}
	r.runs[runID] = run
	r.mu.Unlock()

	var wg sync.WaitGroup
	for pid, runner := range runners {
		wg.Add(1)
		go func(pid pie.PartitionID, runner Runner) {
			defer wg.Done()
			if err := runner.Run(ctx); err != nil {
				r.mu.Lock()
				if run.err == nil {
					run.err = fmt.Errorf("pie: run %q partition %d: %w", runID, pid, err)
				}
				r.mu.Unlock()
			}
		}(pid, runner)
	}
	go func() {
		wg.Wait()
		close(run.done)
	}()
	return nil
}

// Server returns the run's PieServer, for the RPC handlers to route into.
func (r *Runs) Server(runID string) (*PieServer, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run, ok := r.runs[runID]
	if !ok {
		return nil, false
	}
	return run.srv, true
}

// Touch records that a run's coordinator is still talking to this node, so
// the reaper leaves it alone.
func (r *Runs) Touch(runID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if run, ok := r.runs[runID]; ok {
		run.touched = r.opts.Now()
	}
}

// Wait blocks until every fragment loop for a run has returned, and reports
// the first failure among them.
func (r *Runs) Wait(ctx context.Context, runID string) error {
	r.mu.Lock()
	run, ok := r.runs[runID]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("pie: no run %q on this node", runID)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-run.done:
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return run.err
}

// TopKValues returns one partition's best k values.
//
// Same refusals as Values: a run still going, or one that failed, has no
// answer to give — and a partial top-k is worse than a partial result,
// because it looks like a complete ranking.
func (r *Runs) TopKValues(runID string, pid pie.PartitionID, k int, desc bool) ([]uint64, [][]byte, error) {
	runner, err := r.finishedRunner(runID, pid)
	if err != nil {
		return nil, nil, err
	}
	verts, vals := runner.TopK(k, desc)
	return verts, vals, nil
}

// finishedRunner returns a run's runner for a partition, once the run has
// finished successfully.
func (r *Runs) finishedRunner(runID string, pid pie.PartitionID) (Runner, error) {
	r.mu.Lock()
	run, ok := r.runs[runID]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("pie: no run %q on this node", runID)
	}
	select {
	case <-run.done:
	default:
		return nil, fmt.Errorf("pie: run %q partition %d: the fragment loop is still running", runID, pid)
	}
	r.mu.Lock()
	err := run.err
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	runner, ok := run.runners[pid]
	if !ok {
		return nil, fmt.Errorf("pie: run %q does not host partition %d on this node", runID, pid)
	}
	return runner, nil
}

// Values returns one partition's final values, encoded.
//
// It refuses while the run is still going, and refuses a run that failed. A
// partial value map is indistinguishable from a finished one to whoever
// receives it — it is a complete-looking answer over a graph that was never
// fully processed — so the only safe thing to hand back is an error.
func (r *Runs) Values(runID string, pid pie.PartitionID) ([]uint64, [][]byte, error) {
	runner, err := r.finishedRunner(runID, pid)
	if err != nil {
		return nil, nil, err
	}
	verts, vals := runner.Values()
	return verts, vals, nil
}

// Supersteps is how many IncEval rounds this node's fragments ran.
//
// The max, not a sum: every fragment passes the same barriers, so their
// counts agree, and taking the max keeps that an assertion about the answer
// rather than an assumption about the loops.
func (r *Runs) Supersteps(runID string) (uint64, error) {
	r.mu.Lock()
	run, ok := r.runs[runID]
	r.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("pie: no run %q on this node", runID)
	}
	var n uint64
	for _, runner := range run.runners {
		if s := runner.Supersteps(); s > n {
			n = s
		}
	}
	return n, nil
}

// Messages is this node's share of a run's boundary volume.
func (r *Runs) Messages(runID string) (int, error) {
	r.mu.Lock()
	run, ok := r.runs[runID]
	r.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("pie: no run %q on this node", runID)
	}
	n := 0
	for _, runner := range run.runners {
		n += runner.Messages()
	}
	return n, nil
}

// End retires a run: it cancels every fragment loop, waits for them, and
// drops the run's server and state.
//
// Cancelling before waiting is the point. A loop blocked in the barrier will
// never return on its own once the run is over, so an End that only waited
// would hang for as long as the coordinator's deadline allowed.
func (r *Runs) End(runID string) {
	r.mu.Lock()
	run, ok := r.runs[runID]
	delete(r.runs, runID)
	r.mu.Unlock()
	if !ok {
		return
	}
	run.cancel()
	<-run.done
}

// Reap retires every run that has gone untouched for longer than the idle
// timeout, and reports how many. See defaultRunIdleTimeout for why.
func (r *Runs) Reap() int {
	cutoff := r.opts.Now().Add(-r.opts.IdleTimeout)

	r.mu.Lock()
	var stale []string
	for id, run := range r.runs {
		if run.touched.Before(cutoff) {
			stale = append(stale, id)
		}
	}
	r.mu.Unlock()

	for _, id := range stale {
		r.End(id)
	}
	return len(stale)
}

// CloseAll retires every run on this node. Called when the node shuts down.
func (r *Runs) CloseAll() {
	r.mu.Lock()
	ids := make([]string, 0, len(r.runs))
	for id := range r.runs {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, id := range ids {
		r.End(id)
	}
}

// Len is how many runs this node is holding.
func (r *Runs) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.runs)
}

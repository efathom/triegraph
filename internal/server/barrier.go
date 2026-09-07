package server

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

const (
	// barrierPoll is how often the coordinator re-examines the reports it
	// holds for a superstep that has not settled. Fixed policy, not a tuning
	// knob: the bound on the wait is the caller's deadline (see
	// pie.ErrBarrierInvariant), and this only decides how promptly a settled
	// barrier is noticed.
	barrierPoll = 50 * time.Millisecond

	// barrierGrace is how far ahead of the CALLER's deadline the coordinator
	// gives up.
	//
	// It exists so the caller gets the coordinator's diagnosis rather than a
	// bare timeout. gRPC propagates the client's deadline to the handler, so
	// without this margin the two expire together and whichever wins is a
	// race: the client usually sees only "DeadlineExceeded" and never learns
	// which partition was silent. Returning early costs one poll interval of
	// patience and buys a message that names the fault.
	barrierGrace = 2 * barrierPoll
)

// GRPCBarrier is the fragment-side pie.Barrier: it reports superstep counts
// to a coordinator in another process and waits there for the release.
//
// The aggregate crosses the wire as opaque bytes, encoded by codec. The
// coordinator never decodes one — it stores what it was handed and returns it
// in partition order — which is the same contract PieMsg.payload has, for the
// same reason: the wire must not learn the algorithm's types.
type GRPCBarrier[A any] struct {
	runID string
	cl    rpc.PieClient
	codec pie.Codec[A]

	mu sync.Mutex
	// settled records the supersteps this barrier has already seen released,
	// so AwaitRelease after a successful Settled costs no second RPC.
	settled map[uint64]bool
}

func NewGRPCBarrier[A any](runID string, cl rpc.PieClient, codec pie.Codec[A]) *GRPCBarrier[A] {
	return &GRPCBarrier[A]{runID: runID, cl: cl, codec: codec, settled: map[uint64]bool{}}
}

func (b *GRPCBarrier[A]) Report(ctx context.Context, step uint64, pid pie.PartitionID,
	in pie.ReportInput[A]) error {
	// Report is deliberately NOT in rpc.LongLivedStreams: it records a
	// snapshot and returns, so it is held to the deadline rule like every
	// other RPC. Runtime.Run drives this with whatever context the caller
	// gave it, which may carry no deadline at all, and this is the boundary
	// that crosses into a real RPC — the same argument GRPCExchange.Send
	// makes for adding one there.
	rctx, cancel := context.WithTimeout(ctx, rpc.MaxDeadline)
	defer cancel()
	_, err := b.cl.Report(rctx, &rpc.ReportRequest{
		RunId:     b.runID,
		Superstep: step,
		Partition: uint32(pid),
		Sent:      int64(in.Sent),
		Received:  int64(in.Received),
		Local:     b.codec.Encode(in.Local),
		Converged: in.Converged,
		Failure:   in.Failure,
	})
	if err != nil {
		return fmt.Errorf("pie: reporting partition %d for superstep %d: %w", pid, step, err)
	}
	return nil
}

func (b *GRPCBarrier[A]) Settled(ctx context.Context, step uint64) ([]A, bool, error) {
	// No deadline is added here, and that is the point of AwaitRelease's
	// LongLivedStreams exemption: a superstep barrier legitimately outlives
	// MaxDeadline, and the bound on it is the caller's own context.
	resp, err := b.cl.AwaitRelease(ctx, &rpc.ReleaseRequest{RunId: b.runID, Superstep: step})
	if err != nil {
		// A Go error does not survive a gRPC hop, so the sentinel is
		// re-attached on this side from the status code. The coordinator's
		// message is carried through verbatim in both cases; it is the half
		// that names the partition.
		switch status.Code(err) {
		case codes.DeadlineExceeded:
			return nil, false, fmt.Errorf("pie: superstep %d: %w: %s: %w",
				step, pie.ErrBarrierInvariant, status.Convert(err).Message(), context.DeadlineExceeded)
		case codes.Aborted:
			// Aborted is another fragment's reported failure, relayed. It is
			// deliberately NOT wrapped in ErrBarrierInvariant: nothing about
			// the barrier is broken, somebody told it why they stopped, and
			// conflating the two would send whoever reads this looking at the
			// control plane instead of at the partition that failed.
			return nil, false, fmt.Errorf("pie: superstep %d: %w: %s",
				step, pie.ErrFragmentFailed, status.Convert(err).Message())
		}
		return nil, false, fmt.Errorf("pie: awaiting release of superstep %d: %w", step, err)
	}

	raw := resp.GetGlobal()
	out := make([]A, 0, len(raw))
	for i, enc := range raw {
		v, err := b.codec.Decode(enc)
		if err != nil {
			// A malformed aggregate is a real failure, not a zero value: a
			// zero that came from a truncated message is indistinguishable
			// from a real one and would corrupt the fold silently.
			return nil, false, fmt.Errorf("pie: superstep %d: aggregate %d of %d: %w", step, i, len(raw), err)
		}
		out = append(out, v)
	}

	b.mu.Lock()
	b.settled[step] = true
	b.mu.Unlock()
	return out, resp.GetTerminate(), nil
}

// Release is a no-op on this side.
//
// There is no separate release decision to make: a superstep is released
// exactly when it settles, which is the coordinator's call and always has
// been (Runtime.Run has released immediately after settling since M3-1). The
// method stays on the interface because InProcBarrier, where the coordinator
// and the caller are the same object, does have a gate to open.
func (b *GRPCBarrier[A]) Release(step uint64) {}

func (b *GRPCBarrier[A]) AwaitRelease(ctx context.Context, step uint64) error {
	b.mu.Lock()
	done := b.settled[step]
	b.mu.Unlock()
	if done {
		return nil
	}
	_, _, err := b.Settled(ctx, step)
	return err
}

// --- coordinator side ---------------------------------------------------

// barrierReport is one partition's snapshot of a superstep.
type barrierReport struct {
	sent      int64
	received  int64
	local     []byte
	converged bool
	failure   string
}

// barrierKey is (superstep, partition); run_id is fixed per PieServer, so the
// pair is the (run_id, superstep, partition) triple ReportRequest documents.
type barrierKey struct {
	superstep uint64
	partition uint32
}

// Report records one fragment's counts for a superstep.
//
// A report is a SNAPSHOT keyed by its triple, never an increment, which is
// what makes a gRPC retry harmless: re-applying the same snapshot changes
// nothing. Accumulating instead would let one duplicated retry push the
// totals into agreement on counts no fragment ever reported, releasing a
// superstep with messages still in flight — the same class of silent
// corruption Deliver's dedup guard exists to prevent.
func (s *PieServer) Report(ctx context.Context, req *rpc.ReportRequest) (*rpc.ReportResponse, error) {
	if req.GetRunId() != s.runID {
		return nil, status.Errorf(codes.FailedPrecondition,
			"pie: barrier report for run %q reached run %q", req.GetRunId(), s.runID)
	}
	pid := pie.PartitionID(req.GetPartition())
	if !slices.Contains(s.participants, pid) {
		return nil, status.Errorf(codes.FailedPrecondition,
			"pie: barrier report from partition %d, which is not a participant of run %q", pid, s.runID)
	}
	if req.GetSent() < 0 || req.GetReceived() < 0 {
		return nil, status.Errorf(codes.InvalidArgument,
			"pie: partition %d reported sent %d received %d; counts are never negative",
			pid, req.GetSent(), req.GetReceived())
	}

	k := barrierKey{superstep: req.GetSuperstep(), partition: req.GetPartition()}

	s.barMu.Lock()
	defer s.barMu.Unlock()
	if prev, ok := s.reports[k]; ok && req.GetFailure() == "" &&
		(req.GetSent() < prev.sent || req.GetReceived() < prev.received) {
		// Counts are monotonic within a superstep, so a report that would
		// lower either one is a duplicate that overtook a fresher report.
		// Applying it would un-settle a barrier that is already complete.
		//
		// A report carrying a FAILURE is exempt: a fragment that has stopped
		// reports whatever counts it had reached, which may be lower than its
		// last successful report, and dropping that report as stale would
		// lose the only notice anyone gets that the run is over.
		return &rpc.ReportResponse{}, nil
	}
	// Clone the payload: req's bytes belong to the gRPC decode for this call,
	// so keeping the slice header alone would alias memory the caller may
	// reuse after Report returns (the same hazard Deliver documents).
	var local []byte
	if p := req.GetLocal(); p != nil {
		local = append([]byte(nil), p...)
	}
	s.reports[k] = barrierReport{
		sent: req.GetSent(), received: req.GetReceived(), local: local,
		converged: req.GetConverged(), failure: req.GetFailure(),
	}
	return &rpc.ReportResponse{}, nil
}

// AwaitRelease blocks until every participant has reported the superstep and
// the global sent/received totals agree, then returns their aggregates in
// ascending partition order.
//
// A mismatch is not a failure. Once reports travel over a network a fragment
// can report before another fragment's delivery to it has landed, so the
// coordinator re-collects every barrierPoll. What fails is a mismatch that
// outlives the caller's patience: the deadline is the bound, and the error
// names what was still missing.
func (s *PieServer) AwaitRelease(ctx context.Context, req *rpc.ReleaseRequest) (*rpc.ReleaseResponse, error) {
	if req.GetRunId() != s.runID {
		return nil, status.Errorf(codes.FailedPrecondition,
			"pie: release request for run %q reached run %q", req.GetRunId(), s.runID)
	}
	if len(s.participants) == 0 {
		// A PieServer with no participants is a data-plane node. Blocking
		// here would report a phantom lagging partition at the deadline and
		// hide a wiring mistake behind a timeout.
		return nil, status.Errorf(codes.FailedPrecondition,
			"pie: run %q: this node is not the barrier coordinator (no participants configured)", s.runID)
	}

	step := req.GetSuperstep()
	deadline, timed := ctx.Deadline()
	for {
		globals, terminate, ok, why, fail := s.collectBarrier(step)
		if fail != "" {
			// Aborted, not DeadlineExceeded: a fragment told us why it
			// stopped, and every other fragment is blocked here waiting to
			// hear it. Relaying now is the entire reason a fragment reports
			// a failure instead of simply exiting.
			return nil, status.Errorf(codes.Aborted, "pie: superstep %d: %s", step, fail)
		}
		if ok {
			return &rpc.ReleaseResponse{Global: globals, Terminate: terminate}, nil
		}

		wait := barrierPoll
		if timed {
			left := time.Until(deadline) - barrierGrace
			if left <= 0 {
				return nil, status.Errorf(codes.DeadlineExceeded,
					"pie: superstep %d never settled: %s", step, why)
			}
			wait = min(wait, left)
		}
		select {
		case <-ctx.Done():
			return nil, status.Errorf(codes.DeadlineExceeded,
				"pie: superstep %d never settled: %s", step, why)
		case <-time.After(wait):
		}
	}
}

// collectBarrier reports whether a superstep has settled, and if not, why —
// phrased so the caller's deadline error names something actionable.
//
// Settlement is sticky: once a superstep has been released, later reports
// cannot un-release it. A released superstep's fragments have already moved
// on, and re-opening a gate that was closed behind them would be worse than
// any mismatch it could correct.
func (s *PieServer) collectBarrier(step uint64) (aggs [][]byte, terminate, ok bool, why, fail string) {
	s.barMu.Lock()
	defer s.barMu.Unlock()

	// A failure is checked before completeness: a fragment that has already
	// said it cannot continue will never report again, so waiting for the
	// rest is waiting for a run that is over.
	for _, p := range s.participants {
		if r, has := s.reports[barrierKey{superstep: step, partition: uint32(p)}]; has && r.failure != "" {
			return nil, false, false, "", fmt.Sprintf("partition %d: %s", p, r.failure)
		}
	}

	if rel, has := s.releasedAggs[step]; has {
		return rel.aggs, rel.terminate, true, "", ""
	}

	var silent []string
	for _, p := range s.participants {
		if _, has := s.reports[barrierKey{superstep: step, partition: uint32(p)}]; !has {
			silent = append(silent, fmt.Sprintf("partition %d", p))
		}
	}
	if len(silent) > 0 {
		return nil, false, false, "no report from " + strings.Join(silent, ", "), ""
	}

	var sent, received int64
	converged := true
	out := make([][]byte, 0, len(s.participants))
	counts := make([]string, 0, len(s.participants))
	for _, p := range s.participants {
		r := s.reports[barrierKey{superstep: step, partition: uint32(p)}]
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
		// owed it what — so every participant's counts go in the message
		// rather than a guess at one.
		return nil, false, false,
			fmt.Sprintf("sent %d != received %d: %s", sent, received, strings.Join(counts, "; ")), ""
	}

	// The run is over only when delivery is complete, nothing was sent for
	// this superstep, and EVERY partition converged. All three are needed:
	// convergence alone trusts each fragment's local verdict while a
	// neighbour may still be pushing at it, and an empty superstep alone says
	// nothing about whether anyone is still changing.
	done := sent == 0 && converged
	s.releasedAggs[step] = releasedStep{aggs: out, terminate: done}
	return out, done, true, "", ""
}

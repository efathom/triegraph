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
	// Report hands one fragment's counts and local aggregate for a superstep.
	//
	// A report is a SNAPSHOT, and repeatable: a later Report for the same
	// (step, partition) supersedes the earlier one. That is what lets a
	// re-collect make progress — under an Exchange that is asynchronous to
	// delivery a receiver's count rises after it has already reported, and a
	// barrier re-reading a frozen first report would wait forever.
	Report(ctx context.Context, step uint64, pid PartitionID, sent, received int, local A) error
	// Settled blocks until every fragment has reported and sent == received,
	// re-collecting on mismatch. It returns the aggregates in partition
	// order, for the caller to Combine.
	//
	// On ctx expiry it returns an error wrapping both ErrBarrierInvariant and
	// the context error, naming the lagging partition and its counts.
	Settled(ctx context.Context, step uint64) ([]A, error)
	// Release opens the gate for step; AwaitRelease returns once it is
	// called. Release is idempotent.
	Release(step uint64)
	AwaitRelease(ctx context.Context, step uint64) error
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
}

type barrierReport[A any] struct {
	sent     int
	received int
	local    A
}

func NewInProcBarrier[A any](pids []PartitionID) *InProcBarrier[A] {
	sorted := slices.Clone(pids)
	slices.Sort(sorted)
	return &InProcBarrier[A]{
		pids:  sorted,
		steps: map[uint64]map[PartitionID]barrierReport[A]{},
		gates: map[uint64]chan struct{}{},
		done:  map[uint64]bool{},
	}
}

func (b *InProcBarrier[A]) Report(ctx context.Context, step uint64, pid PartitionID,
	sent, received int, local A) error {
	// ctx is unused: recording a snapshot never blocks. It is in the
	// signature because the gRPC implementation's Report is an RPC.
	_ = ctx
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slices.Contains(b.pids, pid) {
		return fmt.Errorf("pie: barrier report from unregistered partition %d", pid)
	}
	if b.steps[step] == nil {
		b.steps[step] = map[PartitionID]barrierReport[A]{}
	}
	b.steps[step][pid] = barrierReport[A]{sent: sent, received: received, local: local}
	return nil
}

func (b *InProcBarrier[A]) Settled(ctx context.Context, step uint64) ([]A, error) {
	// The re-collect loop lives here rather than in the caller so that both
	// Barrier implementations share one policy. It exists even though
	// in-process delivery is synchronous — so that the gRPC barrier, where a
	// mismatch is routine rather than impossible, is not the first place this
	// loop ever runs.
	t := time.NewTicker(recollectInterval)
	defer t.Stop()
	for {
		b.mu.Lock()
		out, ok, why := b.collect(step)
		b.mu.Unlock()
		if ok {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("pie: superstep %d: %w: %s: %w",
				step, ErrBarrierInvariant, why, ctx.Err())
		case <-t.C:
		}
	}
}

// collect reports whether this superstep has settled, and if not, why —
// phrased so the caller's deadline error names something actionable.
//
// Callers hold b.mu.
func (b *InProcBarrier[A]) collect(step uint64) ([]A, bool, string) {
	reps := b.steps[step]

	var silent []string
	for _, p := range b.pids {
		if _, ok := reps[p]; !ok {
			silent = append(silent, fmt.Sprintf("partition %d", p))
		}
	}
	if len(silent) > 0 {
		return nil, false, "no report from " + strings.Join(silent, ", ")
	}

	var sent, received int
	out := make([]A, 0, len(b.pids))
	counts := make([]string, 0, len(b.pids))
	for _, p := range b.pids {
		r := reps[p]
		sent += r.sent
		received += r.received
		out = append(out, r.local)
		counts = append(counts, fmt.Sprintf("partition %d sent %d received %d", p, r.sent, r.received))
	}
	if sent != received {
		// Which partition is behind cannot be attributed from counts alone —
		// a report says what a fragment sent and what it received, never who
		// owed it what — so every partition's counts go in the message rather
		// than a guess at one.
		return nil, false, fmt.Sprintf("sent %d != received %d: %s", sent, received, strings.Join(counts, "; "))
	}
	return out, true, ""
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

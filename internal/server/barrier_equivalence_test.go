package server

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"triegraph/internal/analytics"
	"triegraph/internal/pie"
	"triegraph/internal/pie/algo"
)

// The five-vertex PageRank fixture from internal/pie/algo, split across two
// partitions so a cycle straddles the boundary. Vertex 5 is dangling, which
// forces the aggregate channel to carry real work: its mass can only get back
// to the other partition's vertices through PRAgg.Dangling.
//
// PageRank rather than MaxID on purpose. MaxID's aggregate is struct{}, so a
// run over the gRPC barrier would prove only that counts crossed the wire;
// PRAgg makes the run depend on the aggregate arriving intact, since the
// (1-d)/N base is unobtainable by any single fragment.
var prBarrierGraph = map[uint64][]uint64{1: {2, 3}, 2: {3}, 3: {1}, 4: {1}, 5: {}}

func prBarrierFragments() []pie.FragmentView {
	owned := map[pie.PartitionID][]uint64{1: {1, 2}, 2: {3, 4, 5}}
	var out []pie.FragmentView
	for _, pid := range []pie.PartitionID{1, 2} {
		f := &memFragment{
			pid:     pid,
			graph:   analytics.NewMapGraph(prBarrierGraph),
			owns:    map[uint64]bool{},
			ownerOf: map[uint64]pie.PartitionID{},
		}
		for _, v := range owned[pid] {
			f.owns[v] = true
		}
		for other, vs := range owned {
			if other == pid {
				continue
			}
			for _, v := range vs {
				f.ownerOf[v] = other
			}
		}
		out = append(out, f)
	}
	return out
}

// THE load-bearing test of this milestone.
//
// An early release is invisible in every other way: a barrier that opens the
// gate before delivery is complete produces a run that terminates cleanly,
// reports a fixpoint, and returns an answer. Only comparing it against the
// control plane that is known correct shows the difference. Values,
// Supersteps and Messages are all compared — a comparison of Values alone
// would pass a gRPC barrier that took twice as many rounds, or shipped twice
// the boundary volume, to reach the same ranks.
func TestControlPlanesAgree(t *testing.T) {
	inproc := runPRWithBarrier(t, nil, false)
	overGRPC := runPRWithBarrier(t, nil, true)
	assertRunsIdentical(t, "in-process barrier", inproc, "gRPC barrier", overGRPC)
}

// The re-collect loop, actually executed.
//
// Both exchanges in this codebase are synchronous to delivery, so nothing in
// the tree makes sent != received on a first poll — which would leave the
// loop written and never run, the failure mode M3-4's reviews caught twice.
// deferredPlane supplies what is missing: a Send that returns before its
// batch is visible to the destination. The run must still reach the same
// answer, in the same number of supersteps, at the same boundary volume.
func TestGRPCBarrierRecollectsUnderDeferredDelivery(t *testing.T) {
	plain := runPRWithBarrier(t, nil, false)

	var plane *deferredPlane
	deferred := runPRWithBarrier(t, &plane, true)

	assertRunsIdentical(t, "synchronous delivery", plain, "deferred delivery", deferred)

	// Assert the path was exercised rather than assuming the wrapper did
	// anything: a deferred plane that never actually deferred would make this
	// test a second copy of the one above.
	if got := plane.deferrals(); got == 0 {
		t.Fatal("no batch was ever deferred; the re-collect loop was not exercised " +
			"and this test proves nothing the plain equivalence test does not")
	} else {
		t.Logf("deferred %d batches, forcing that many barrier re-collects", got)
	}
	if err := plane.err(); err != nil {
		t.Fatalf("a deferred batch failed to land: %v", err)
	}
}

func assertRunsIdentical(t *testing.T, aName string, a pie.Result[float64], bName string, b pie.Result[float64]) {
	t.Helper()
	if len(a.Values) != len(b.Values) {
		t.Fatalf("%s produced %d ranks, %s %d", aName, len(a.Values), bName, len(b.Values))
	}
	// Exact equality, not an epsilon. Both arms run the same arithmetic in the
	// same order; PRAggCodec round-trips a float64 through its IEEE-754 bits,
	// so the only thing that can move a rank here is a barrier behaving
	// differently — which is the whole point.
	for v, want := range a.Values {
		if got := b.Values[v]; got != want {
			t.Errorf("vertex %d: %s %v, %s %v", v, aName, want, bName, got)
		}
	}
	if a.Supersteps != b.Supersteps {
		t.Errorf("Supersteps diverged: %s %d, %s %d", aName, a.Supersteps, bName, b.Supersteps)
	}
	if a.Messages != b.Messages {
		t.Errorf("Messages diverged: %s %d, %s %d", aName, a.Messages, bName, b.Messages)
	}
}

// runPRWithBarrier runs the fixture through one control plane. overGRPC picks
// the barrier; when plane is non-nil the message plane defers delivery, and
// the wrapper is handed back through it so the test can assert it was used.
func runPRWithBarrier(t *testing.T, plane **deferredPlane, overGRPC bool) pie.Result[float64] {
	t.Helper()
	pids := []pie.PartitionID{1, 2}

	var bar pie.Barrier[algo.PRAgg]
	if overGRPC {
		coord := NewPieServer("run-barrier-equivalence", pids...)
		bar = NewGRPCBarrier[algo.PRAgg]("run-barrier-equivalence",
			startBufconnPieServer(t, coord), algo.PRAggCodec{})
	} else {
		bar = pie.NewInProcBarrier[algo.PRAgg](pids)
	}

	x := pie.NewInProc[float64](pids)
	ex := func(pid pie.PartitionID) pie.Exchange[float64] { return x.For(pid) }
	if plane != nil {
		d := newDeferredPlane(x, pids)
		*plane = d
		ex = d.For
	}

	// A generous deadline, not none: a barrier that genuinely wedges must fail
	// this test rather than hang it, and the deadline is the only bound the
	// barrier has.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	res, err := pie.NewRuntime[float64, algo.PRAgg](pie.Options{MaxSupersteps: 1000}, bar).
		Run(ctx, algo.PageRank{}, prBarrierFragments(), ex, x.Release)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// --- deferred delivery ---------------------------------------------------

// deferredPlane wraps an InProc message plane so a Send returns BEFORE its
// batch is visible to the destination.
//
// This is the precondition Runtime.settled used to rest on, deliberately
// broken. Both real exchanges are synchronous to delivery — inprocSide.Send
// appends under the shared lock, GRPCExchange.Send blocks on a Deliver the
// receiver has fully applied — so under either of them the barrier's first
// poll is always a complete answer and the re-collect loop never iterates.
//
// Delivery is held until the destination's counts have been polled twice for
// that superstep, rather than for a wall-clock interval: the barrier polls on
// a fixed 50ms tick, so "one poll later" is deterministic, whereas a timer
// would race the tick and make the test's duration depend on scheduling.
type deferredPlane struct {
	inner *pie.InProc[float64]

	mu sync.Mutex
	// sent is this plane's own count, incremented when Send RETURNS rather
	// than when the batch lands — that asymmetry is the whole point.
	sent map[pie.PartitionID]map[uint64]int
	// staged holds batches by destination partition and superstep.
	staged map[pie.PartitionID]map[uint64][]pie.Msg[float64]
	// asked counts barrier polls of a destination's count for a superstep.
	asked     map[pie.PartitionID]map[uint64]int
	deferred  int
	firstErr  error
	partition []pie.PartitionID
}

func newDeferredPlane(inner *pie.InProc[float64], pids []pie.PartitionID) *deferredPlane {
	d := &deferredPlane{
		inner:     inner,
		sent:      map[pie.PartitionID]map[uint64]int{},
		staged:    map[pie.PartitionID]map[uint64][]pie.Msg[float64]{},
		asked:     map[pie.PartitionID]map[uint64]int{},
		partition: slices.Clone(pids),
	}
	for _, p := range pids {
		d.sent[p] = map[uint64]int{}
		d.staged[p] = map[uint64][]pie.Msg[float64]{}
		d.asked[p] = map[uint64]int{}
	}
	return d
}

func (d *deferredPlane) For(pid pie.PartitionID) pie.Exchange[float64] {
	return &deferredSide{plane: d, pid: pid, inner: d.inner.For(pid)}
}

func (d *deferredPlane) deferrals() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deferred
}

func (d *deferredPlane) err() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.firstErr
}

type deferredSide struct {
	plane *deferredPlane
	pid   pie.PartitionID
	inner pie.Exchange[float64]
}

func (s *deferredSide) Send(ctx context.Context, step uint64, msgs []pie.Msg[float64]) error {
	d := s.plane
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sent[s.pid][step] += len(msgs)
	for _, m := range msgs {
		if _, ok := d.staged[m.Dst]; !ok {
			return nil // an unregistered destination; the fixture has none
		}
		d.staged[m.Dst][step] = append(d.staged[m.Dst][step], m)
		d.deferred++
	}
	return nil
}

func (s *deferredSide) Recv(ctx context.Context, step uint64) ([]pie.Msg[float64], error) {
	// No flush here. Recv runs only after the barrier has released, so
	// anything still staged at this point was dropped by an early release —
	// which is exactly the failure this fixture exists to expose.
	return s.inner.Recv(ctx, step)
}

func (s *deferredSide) Sent(step uint64) int {
	d := s.plane
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sent[s.pid][step]
}

// Received lands this partition's staged batches on the SECOND poll for a
// superstep, so the barrier's first poll always sees a mismatch and has to
// re-collect.
func (s *deferredSide) Received(step uint64) int {
	d := s.plane
	d.mu.Lock()
	d.asked[s.pid][step]++
	ready := d.asked[s.pid][step] >= 2
	var batch []pie.Msg[float64]
	if ready {
		batch = d.staged[s.pid][step]
		delete(d.staged[s.pid], step)
	}
	d.mu.Unlock()

	if len(batch) > 0 {
		// Delivered through the real plane so the messages arrive exactly as
		// they would have, only later.
		if err := s.inner.Send(context.Background(), step, batch); err != nil {
			d.mu.Lock()
			if d.firstErr == nil {
				d.firstErr = err
			}
			d.mu.Unlock()
		}
	}
	return s.inner.Received(step)
}

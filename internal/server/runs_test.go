package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// stubRunner stands in for a fragment loop: it blocks until released, then
// returns whatever it was told to.
type stubRunner struct {
	release chan struct{}
	err     error
	verts   []uint64
	vals    [][]byte
	msgs    int
	steps   uint64

	mu      sync.Mutex
	started bool
	ctxErr  error
}

func (s *stubRunner) Run(ctx context.Context) error {
	s.mu.Lock()
	s.started = true
	s.mu.Unlock()
	select {
	case <-s.release:
		return s.err
	case <-ctx.Done():
		s.mu.Lock()
		s.ctxErr = ctx.Err()
		s.mu.Unlock()
		return ctx.Err()
	}
}
func (s *stubRunner) Values() ([]uint64, [][]byte) { return s.verts, s.vals }
func (s *stubRunner) TopK(k int, _ bool) ([]uint64, [][]byte) {
	if k <= 0 || k >= len(s.verts) {
		return s.verts, s.vals
	}
	return s.verts[:k], s.vals[:k]
}
func (s *stubRunner) Messages() int      { return s.msgs }
func (s *stubRunner) Supersteps() uint64 { return s.steps }
func (s *stubRunner) cancelled() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ctxErr
}

func newStub() *stubRunner { return &stubRunner{release: make(chan struct{})} }

func beginRun(t *testing.T, r *Runs, id string, runners map[pie.PartitionID]Runner) {
	t.Helper()
	err := r.Start(id, nil, func(*PieServer) (map[pie.PartitionID]Runner, error) {
		return runners, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// PieServer dedups a batch on (run_id, superstep, src_partition), and runID is
// fixed per server. Two runs sharing one server would therefore see each
// other's first batch for a triple as a duplicate and DROP it — message loss
// wearing the costume of correct dedup, which is the exact failure
// GRPCExchange.Send's group-by-node design exists to prevent. Each run gets
// its own server.
func TestRunsKeepSeparateInboxes(t *testing.T) {
	r := NewRuns(RunsOptions{})
	defer r.CloseAll()

	beginRun(t, r, "run-a", nil)
	beginRun(t, r, "run-b", nil)

	payload := pie.Uint64Codec{}.Encode(7)
	for _, id := range []string{"run-a", "run-b"} {
		srv, ok := r.Server(id)
		if !ok {
			t.Fatalf("no server for %s", id)
		}
		resp, err := srv.Deliver(context.Background(), &rpc.DeliverRequest{
			RunId: id, Superstep: 0, SrcPartition: 1,
			Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: payload}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetAccepted() {
			t.Fatalf("%s: the batch was refused as a duplicate of another RUN's batch "+
				"for the same (superstep, src) pair", id)
		}
		if got := len(srv.Inbox(2, 0)); got != 1 {
			t.Errorf("%s: inbox holds %d messages, want 1", id, got)
		}
	}
}

// End frees the run. A later Deliver for it must be refused rather than
// quietly accepted into a fresh inbox nobody will ever read: a message
// accepted after teardown is a message lost, and the sender's Accepted=true
// says the opposite.
func TestRunsEndFreesTheRun(t *testing.T) {
	r := NewRuns(RunsOptions{})
	defer r.CloseAll()

	stub := newStub()
	beginRun(t, r, "run-a", map[pie.PartitionID]Runner{1: stub})
	if r.Len() != 1 {
		t.Fatalf("Len = %d, want 1", r.Len())
	}

	r.End("run-a")
	if r.Len() != 0 {
		t.Errorf("Len = %d after End, want 0", r.Len())
	}
	if _, ok := r.Server("run-a"); ok {
		t.Error("Server still answers for a run that has ended")
	}
	// The runner's context was cancelled: End must not leave a fragment loop
	// running against state that has been torn down.
	if err := stub.cancelled(); !errors.Is(err, context.Canceled) {
		t.Errorf("the runner's context error is %v, want context.Canceled", err)
	}
}

// A coordinator crash fails its run and there is no resumption, but nothing
// tells the FRAGMENTS that: they hold their State, their arena pins and their
// fragment views until somebody retires the run. The reaper is that somebody.
func TestRunsReapsAnIdleRun(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	r := NewRuns(RunsOptions{IdleTimeout: time.Minute, Now: clock})
	defer r.CloseAll()

	beginRun(t, r, "idle", map[pie.PartitionID]Runner{1: newStub()})
	beginRun(t, r, "busy", map[pie.PartitionID]Runner{1: newStub()})

	// Half a timeout later, "busy" is touched and "idle" is not.
	now = now.Add(30 * time.Second)
	r.Touch("busy")

	// Past the timeout measured from the start, but not from the touch.
	now = now.Add(40 * time.Second)
	if got := r.Reap(); got != 1 {
		t.Fatalf("Reap retired %d runs, want 1", got)
	}
	if _, ok := r.Server("idle"); ok {
		t.Error("the idle run survived the reaper")
	}
	if _, ok := r.Server("busy"); !ok {
		t.Error("the reaper retired a run that was touched inside its timeout")
	}
}

// A runner that fails must have its error kept and reported, not swallowed
// into a goroutine nobody reads. The coordinator learns about the failure
// through the barrier, but a node's own Collect must not hand back a partial
// answer as though the run had succeeded.
func TestRunsRecordsARunnerFailure(t *testing.T) {
	r := NewRuns(RunsOptions{})
	defer r.CloseAll()

	boom := errors.New("fragment: cursor failed")
	stub := newStub()
	stub.err = boom
	beginRun(t, r, "run-a", map[pie.PartitionID]Runner{1: stub})

	close(stub.release)
	if err := r.Wait(context.Background(), "run-a"); !errors.Is(err, boom) {
		t.Fatalf("Wait = %v, want the runner's failure", err)
	}
	if _, _, err := r.Values("run-a", 1); !errors.Is(err, boom) {
		t.Errorf("Values = %v, want the run's failure rather than a partial answer", err)
	}
}

// Values before the run has finished is a partial answer wearing a finished
// answer's clothes.
func TestRunsRefusesValuesBeforeTheRunFinishes(t *testing.T) {
	r := NewRuns(RunsOptions{})
	defer r.CloseAll()

	stub := newStub()
	stub.verts = []uint64{1}
	stub.vals = [][]byte{{0}}
	beginRun(t, r, "run-a", map[pie.PartitionID]Runner{1: stub})

	if _, _, err := r.Values("run-a", 1); err == nil {
		t.Fatal("Values answered while the fragment loop was still running")
	}

	close(stub.release)
	if err := r.Wait(context.Background(), "run-a"); err != nil {
		t.Fatal(err)
	}
	verts, vals, err := r.Values("run-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(verts) != 1 || len(vals) != 1 {
		t.Errorf("Values = %v/%v, want one vertex and one value", verts, vals)
	}
}

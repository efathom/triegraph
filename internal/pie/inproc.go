package pie

import (
	"context"
	"fmt"
	"sync"
)

// Exchange is one fragment's view of the message plane.
type Exchange[S any] interface {
	// Send delivers msgs produced during superstep. Each message carries its
	// own destination partition.
	Send(ctx context.Context, superstep uint64, msgs []Msg[S]) error
	// Recv returns every message addressed to this fragment for superstep,
	// blocking until the runtime's barrier establishes that delivery is
	// complete. A fragment cannot know that locally: only the global
	// sent == received comparison establishes it.
	Recv(ctx context.Context, superstep uint64) ([]Msg[S], error)
	// Sent and Received report this fragment's counts for the barrier.
	Sent(superstep uint64) int
	Received(superstep uint64) int
}

// InProc is the single-process Exchange. It is not a test double: fragments
// co-located on one node should skip the network.
type InProc[S any] struct {
	mu            sync.Mutex
	inbox         map[PartitionID]map[uint64][]Msg[S]
	sent          map[PartitionID]map[uint64]int
	released      map[uint64]chan struct{}
	releasedSteps map[uint64]bool // Track which supersteps have been released; Release is idempotent.
}

func NewInProc[S any](pids []PartitionID) *InProc[S] {
	x := &InProc[S]{
		inbox:         map[PartitionID]map[uint64][]Msg[S]{},
		sent:          map[PartitionID]map[uint64]int{},
		released:      map[uint64]chan struct{}{},
		releasedSteps: map[uint64]bool{},
	}
	for _, p := range pids {
		x.inbox[p] = map[uint64][]Msg[S]{}
		x.sent[p] = map[uint64]int{}
	}
	return x
}

// For returns the Exchange bound to one partition.
func (x *InProc[S]) For(pid PartitionID) Exchange[S] { return &inprocSide[S]{x: x, pid: pid} }

// Release marks a superstep's delivery complete, unblocking every Recv.
// Release is idempotent; calling it multiple times for the same superstep is safe.
func (x *InProc[S]) Release(superstep uint64) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.releasedSteps[superstep] {
		return // Already released, idempotent.
	}
	c, ok := x.released[superstep]
	if !ok {
		c = make(chan struct{})
		x.released[superstep] = c
	}
	x.releasedSteps[superstep] = true
	close(c)
}

func (x *InProc[S]) gate(superstep uint64) chan struct{} {
	x.mu.Lock()
	defer x.mu.Unlock()
	c, ok := x.released[superstep]
	if !ok {
		c = make(chan struct{})
		x.released[superstep] = c
	}
	return c
}

type inprocSide[S any] struct {
	x   *InProc[S]
	pid PartitionID
}

func (s *inprocSide[S]) Send(ctx context.Context, superstep uint64, msgs []Msg[S]) error {
	// ctx is not used since Send never blocks.
	s.x.mu.Lock()
	defer s.x.mu.Unlock()

	// Validate the whole batch — every destination, and the sender itself
	// — before mutating anything. Checking as-we-go would deliver the
	// messages before the bad one and then error, leaving received > sent
	// for this superstep (a batch [{Dst:2},{Dst:3}] with 3 unregistered
	// would deposit the message to 2 before failing on 3); checking the
	// sender only after the append loop has the same problem in reverse, an
	// unregistered sender depositing every message before erroring.
	// Validating everything up front means an error here is a guarantee
	// that nothing in the batch was delivered.
	if _, ok := s.x.sent[s.pid]; !ok {
		return fmt.Errorf("sender partition %d not registered", s.pid)
	}
	for _, m := range msgs {
		if _, ok := s.x.inbox[m.Dst]; !ok {
			return fmt.Errorf("destination partition %d not registered", m.Dst)
		}
	}

	for _, m := range msgs {
		s.x.inbox[m.Dst][superstep] = append(s.x.inbox[m.Dst][superstep], m)
	}
	s.x.sent[s.pid][superstep] += len(msgs)
	return nil
}

func (s *inprocSide[S]) Recv(ctx context.Context, superstep uint64) ([]Msg[S], error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.x.gate(superstep):
	}
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	// A copy, not the backing slice — same hazard PieServer.Inbox's doc
	// comment spells out (internal/server/pie.go): this feeds straight into
	// IncEval's msgs argument, and a caller that sorts, zeroes, or reuses
	// that slice's backing array would corrupt this exchange's own stored
	// state, corrupting a later Recv for the same key.
	src := s.x.inbox[s.pid][superstep]
	out := make([]Msg[S], len(src))
	copy(out, src)
	return out, nil
}

func (s *inprocSide[S]) Sent(superstep uint64) int {
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	return s.x.sent[s.pid][superstep]
}

func (s *inprocSide[S]) Received(superstep uint64) int {
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	return len(s.x.inbox[s.pid][superstep])
}

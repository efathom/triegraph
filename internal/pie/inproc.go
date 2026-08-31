package pie

import (
	"context"
	"sync"
)

// Exchange is one fragment's view of the message plane.
type Exchange interface {
	// Send delivers msgs produced during superstep. Each message carries its
	// own destination partition.
	Send(ctx context.Context, superstep uint64, msgs []Msg) error
	// Recv returns every message addressed to this fragment for superstep,
	// blocking until the runtime's barrier establishes that delivery is
	// complete. A fragment cannot know that locally: only the global
	// sent == received comparison establishes it.
	Recv(ctx context.Context, superstep uint64) ([]Msg, error)
	// Sent and Received report this fragment's counts for the barrier.
	Sent(superstep uint64) int
	Received(superstep uint64) int
}

// InProc is the single-process Exchange. It is not a test double: fragments
// co-located on one node should skip the network.
type InProc struct {
	mu       sync.Mutex
	inbox    map[PartitionID]map[uint64][]Msg
	sent     map[PartitionID]map[uint64]int
	released map[uint64]chan struct{}
}

func NewInProc(pids []PartitionID) *InProc {
	x := &InProc{
		inbox:    map[PartitionID]map[uint64][]Msg{},
		sent:     map[PartitionID]map[uint64]int{},
		released: map[uint64]chan struct{}{},
	}
	for _, p := range pids {
		x.inbox[p] = map[uint64][]Msg{}
		x.sent[p] = map[uint64]int{}
	}
	return x
}

// For returns the Exchange bound to one partition.
func (x *InProc) For(pid PartitionID) Exchange { return &inprocSide{x: x, pid: pid} }

// Release marks a superstep's delivery complete, unblocking every Recv.
func (x *InProc) Release(superstep uint64) { close(x.gate(superstep)) }

func (x *InProc) gate(superstep uint64) chan struct{} {
	x.mu.Lock()
	defer x.mu.Unlock()
	c, ok := x.released[superstep]
	if !ok {
		c = make(chan struct{})
		x.released[superstep] = c
	}
	return c
}

type inprocSide struct {
	x   *InProc
	pid PartitionID
}

func (s *inprocSide) Send(ctx context.Context, superstep uint64, msgs []Msg) error {
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	for _, m := range msgs {
		s.x.inbox[m.Dst][superstep] = append(s.x.inbox[m.Dst][superstep], m)
	}
	s.x.sent[s.pid][superstep] += len(msgs)
	return nil
}

func (s *inprocSide) Recv(ctx context.Context, superstep uint64) ([]Msg, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.x.gate(superstep):
	}
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	return s.x.inbox[s.pid][superstep], nil
}

func (s *inprocSide) Sent(superstep uint64) int {
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	return s.x.sent[s.pid][superstep]
}

func (s *inprocSide) Received(superstep uint64) int {
	s.x.mu.Lock()
	defer s.x.mu.Unlock()
	return len(s.x.inbox[s.pid][superstep])
}

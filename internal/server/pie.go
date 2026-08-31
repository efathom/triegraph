package server

import (
	"context"
	"fmt"
	"sync"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// PieServer receives boundary messages for one run.
//
// Messages travel peer-to-peer, node to owning partition, so this is the data
// plane; the coordinator only ever sees counts.
type PieServer struct {
	rpc.UnimplementedPieServer

	runID string

	mu    sync.Mutex
	inbox map[pie.PartitionID]map[uint64][]pie.Msg
	// seen keys a batch by (superstep, src) — with runID fixed per server,
	// that is the (run_id, superstep, src_partition) triple.
	seen map[batchKey]bool
}

type batchKey struct {
	superstep uint64
	src       uint32
}

func NewPieServer(runID string) *PieServer {
	return &PieServer{
		runID: runID,
		inbox: map[pie.PartitionID]map[uint64][]pie.Msg{},
		seen:  map[batchKey]bool{},
	}
}

func (s *PieServer) Deliver(ctx context.Context, req *rpc.DeliverRequest) (*rpc.DeliverResponse, error) {
	if req.GetRunId() != s.runID {
		return nil, fmt.Errorf("pie: batch for run %q reached run %q", req.GetRunId(), s.runID)
	}
	k := batchKey{superstep: req.GetSuperstep(), src: req.GetSrcPartition()}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen[k] {
		// A retry. Accepting it again would double-count into the aggregate.
		return &rpc.DeliverResponse{Accepted: false}, nil
	}
	s.seen[k] = true
	for _, m := range req.GetMsgs() {
		p := pie.PartitionID(m.GetDstPartition())
		if s.inbox[p] == nil {
			s.inbox[p] = map[uint64][]pie.Msg{}
		}
		s.inbox[p][req.GetSuperstep()] = append(s.inbox[p][req.GetSuperstep()], pie.Msg{
			Dst:    p,
			Vertex: m.GetVertex(),
			Value:  m.GetValue(),
		})
	}
	return &rpc.DeliverResponse{Accepted: true}, nil
}

// Inbox returns what has landed for one partition at one superstep.
//
// A copy, not the backing slice: this is about to feed straight into
// IncEval's msgs argument, and a caller that sorts, zeroes, or reuses that
// slice's backing array would corrupt the server's own state — a later
// Inbox call for the same key would observe the caller's mutation.
func (s *PieServer) Inbox(pid pie.PartitionID, superstep uint64) []pie.Msg {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.inbox[pid][superstep]
	out := make([]pie.Msg, len(src))
	copy(out, src)
	return out
}

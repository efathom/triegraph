package server

import (
	"context"
	"fmt"
	"sync"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// GRPCExchange sends boundary messages peer-to-peer to the node owning each
// destination partition, and reads its own from the local PieServer.
//
// S is the algorithm's value type; GRPCExchange encodes and decodes it with
// codec at the wire boundary. PieServer, underneath, never sees S at all —
// see RawMsg below.
type GRPCExchange[S any] struct {
	runID string
	self  pie.PartitionID
	place pie.Placement
	dial  func(pie.NodeID) (rpc.PieClient, error)
	local *PieServer
	codec pie.Codec[S]

	mu   sync.Mutex
	sent map[uint64]int
}

func NewGRPCExchange[S any](runID string, self pie.PartitionID, p pie.Placement,
	dial func(pie.NodeID) (rpc.PieClient, error), local *PieServer, codec pie.Codec[S]) pie.Exchange[S] {
	return &GRPCExchange[S]{
		runID: runID, self: self, place: p, dial: dial, local: local, codec: codec,
		sent: map[uint64]int{},
	}
}

// Send groups messages by destination NODE, not destination partition, and
// issues one Deliver per (node, superstep).
//
// PieServer dedups a batch on (run_id, superstep, src_partition). Grouping
// by partition instead would mean that whenever two destination partitions
// happen to live on the same node -- the ordinary case, not an exotic one --
// that node gets two Deliver calls carrying that identical triple with
// different payloads. Its dedup guard cannot tell the second from a retry of
// the first, and drops it: real messages lost to correct-looking dedup, with
// no error anywhere (see TestGRPCExchangeGroupsByNodeNotByPartition, which
// fails against the per-partition version and passes here). Grouping by node
// keeps the triple unique per receiver -- PieServer.Deliver already routes
// each message in a batch to its own destination partition, so a batch
// spanning several destination partitions on one node needs no server
// change -- and it costs fewer RPCs besides.
func (g *GRPCExchange[S]) Send(ctx context.Context, superstep uint64, msgs []pie.Msg[S]) error {
	byNode := map[pie.NodeID][]*rpc.PieMsg{}
	for _, m := range msgs {
		node, err := g.place.NodeFor(m.Dst)
		if err != nil {
			return err
		}
		byNode[node] = append(byNode[node], &rpc.PieMsg{
			DstPartition: uint32(m.Dst), Vertex: m.Vertex, Payload: g.codec.Encode(m.Value),
		})
	}
	for node, batch := range byNode {
		cl, err := g.dial(node)
		if err != nil {
			return err
		}
		// The server's deadline interceptor (spec §11.4) refuses any RPC
		// whose context carries none, and Runtime.Run drives this with a
		// bare context.Background(). This is the one place that context
		// crosses into a real RPC, so this is where the deadline has to be
		// added -- Runtime cannot know it is about to talk to a network.
		dctx, cancel := context.WithTimeout(ctx, rpc.MaxDeadline)
		resp, err := cl.Deliver(dctx, &rpc.DeliverRequest{
			RunId: g.runID, Superstep: superstep,
			SrcPartition: uint32(g.self), Msgs: batch,
		})
		cancel()
		if err != nil {
			return err
		}
		// Accepted is false exactly when the receiver had already seen
		// this (run_id, superstep, src_partition) triple and dropped the
		// batch as a dedup duplicate (see PieServer.Deliver). No retry
		// policy is configured anywhere -- rpc.DialOptions sets none -- so
		// nothing in this codebase should ever legitimately re-send a
		// Deliver call for the same triple; a dropped batch here is
		// therefore a real anomaly, not routine dedup to shrug off.
		// Ignoring it would let Send count these messages as sent (below)
		// while the receiver never counted them received, which surfaces
		// one barrier later as ErrBarrierInvariant -- the wrong diagnosis,
		// since the actual fault is a dropped batch, not a broken barrier.
		if !resp.GetAccepted() {
			return fmt.Errorf("pie: node %d rejected batch for superstep %d from source partition %d as a duplicate",
				node, superstep, g.self)
		}
	}
	g.mu.Lock()
	g.sent[superstep] += len(msgs)
	g.mu.Unlock()
	return nil
}

func (g *GRPCExchange[S]) Recv(ctx context.Context, superstep uint64) ([]pie.Msg[S], error) {
	raw := g.local.Inbox(g.self, superstep)
	out := make([]pie.Msg[S], 0, len(raw))
	for _, r := range raw {
		v, err := g.codec.Decode(r.Payload)
		if err != nil {
			// A malformed payload is a real failure, not an empty inbox.
			// Returning it as a zero value would be indistinguishable from
			// a legitimate zero and would corrupt the aggregate silently.
			return nil, fmt.Errorf("pie: partition %d superstep %d: %w", g.self, superstep, err)
		}
		out = append(out, pie.Msg[S]{Dst: r.Dst, Vertex: r.Vertex, Value: v})
	}
	return out, nil
}

func (g *GRPCExchange[S]) Sent(superstep uint64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sent[superstep]
}

func (g *GRPCExchange[S]) Received(superstep uint64) int {
	return len(g.local.Inbox(g.self, superstep))
}

// RawMsg is a delivered message with its value still encoded.
//
// PieServer is deliberately not generic: it never interprets a payload,
// only routes it by destination partition and hands it back untouched to
// whichever GRPCExchange (built with the matching pie.Codec) calls Recv —
// so it has no need to know the algorithm's value type S either. One
// PieServer does serve exactly one run (see PieServer's own doc comment and
// Deliver's runID check below, pinned by TestPieServerRejectsAForeignRun),
// but that is not why it stores payloads opaquely; it would do so even if
// it served one algorithm only, because the server side of this boundary
// never needs to decode.
//
// Payload is a private copy owned by whoever holds this RawMsg: Deliver
// clones it off the wire, and Inbox clones it out of the server, so neither
// retaining nor mutating it can affect server state.
type RawMsg struct {
	Dst    pie.PartitionID
	Vertex uint64
	// Payload is a private copy. Decode it, retain it, mutate it — it aliases
	// nothing the server still holds (see PieServer.Inbox).
	Payload []byte
}

// PieServer receives boundary messages for one run.
//
// Messages travel peer-to-peer, node to owning partition, so this is the data
// plane; the coordinator only ever sees counts.
type PieServer struct {
	rpc.UnimplementedPieServer

	runID string

	mu    sync.Mutex
	inbox map[pie.PartitionID]map[uint64][]RawMsg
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
		inbox: map[pie.PartitionID]map[uint64][]RawMsg{},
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
	// An empty batch changes no state, so it must not consume the triple:
	// marking it seen would make a later NON-empty batch for the same
	// (superstep, src) look like a retry and drop real messages with
	// Accepted=false. Empty batches stay idempotent and unmarked.
	if len(req.GetMsgs()) == 0 {
		return &rpc.DeliverResponse{Accepted: true}, nil
	}
	s.seen[k] = true
	for _, m := range req.GetMsgs() {
		p := pie.PartitionID(m.GetDstPartition())
		if s.inbox[p] == nil {
			s.inbox[p] = map[uint64][]RawMsg{}
		}
		// Clone the payload: req's bytes are owned by the gRPC decode for
		// this call, so storing the slice header alone would alias memory
		// the caller may reuse after Deliver returns.
		var payload []byte
		if p := m.GetPayload(); p != nil {
			payload = append([]byte(nil), p...)
		}
		s.inbox[p][req.GetSuperstep()] = append(s.inbox[p][req.GetSuperstep()], RawMsg{
			Dst:     p,
			Vertex:  m.GetVertex(),
			Payload: payload,
		})
	}
	return &rpc.DeliverResponse{Accepted: true}, nil
}

// Inbox returns what has landed for one partition at one superstep.
//
// A deep copy, not the backing slice and not the stored payloads: the
// returned slice has its own backing array AND each RawMsg.Payload has its
// own backing array, so a caller that sorts, zeroes, retains, or mutates
// what it got back cannot corrupt the server's own state — a later Inbox
// call for the same key would otherwise observe the caller's mutation, and
// a retained payload would alias server memory indefinitely.
func (s *PieServer) Inbox(pid pie.PartitionID, superstep uint64) []RawMsg {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.inbox[pid][superstep]
	out := make([]RawMsg, len(src))
	for i, r := range src {
		out[i] = RawMsg{Dst: r.Dst, Vertex: r.Vertex}
		if r.Payload != nil {
			out[i].Payload = append([]byte(nil), r.Payload...)
		}
	}
	return out
}

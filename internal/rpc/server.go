package rpc

import (
	"errors"
	"fmt"
	"io"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Router is the node-side sink for inbound raft messages.
// internal/cluster.Node implements it.
type Router interface {
	// Deliver hands one message to a group. An error means the group is not
	// on this node or is shutting down; it is reported on the batch's ack
	// and is not fatal to the stream.
	Deliver(group uint64, m *raftpb.Message) error
}

// Server is the RaftTransport service.
type Server struct {
	UnimplementedRaftTransportServer
	router Router
}

func NewServer(r Router) *Server { return &Server{router: r} }

// Stream reads batches from a peer for as long as the connection lives.
func (s *Server) Stream(stream RaftTransport_StreamServer) error {
	for {
		batch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil // the peer closed cleanly
		}
		if err != nil {
			return err
		}
		ack, err := s.deliverBatch(batch)
		if err != nil {
			return err
		}
		if err := stream.Send(ack); err != nil {
			return err
		}
	}
}

// deliverBatch demultiplexes one batch to its groups.
//
// A malformed or misrouted message is reported on the ack and skipped, never
// returned as an error: returning would kill the stream, and one bad frame
// from one peer would then stop every partition on this node.
func (s *Server) deliverBatch(batch *RaftBatch) (*RaftAck, error) {
	ack := &RaftAck{}
	var firstErr string
	failed := 0
	for _, gm := range batch.GetMsgs() {
		var m raftpb.Message
		if err := proto.Unmarshal(gm.GetMsg(), &m); err != nil {
			failed++
			if firstErr == "" {
				firstErr = fmt.Sprintf("group %d: undecodable message from node %d: %v",
					gm.GetGroup(), batch.GetFrom(), err)
			}
			continue
		}
		if err := s.router.Deliver(gm.GetGroup(), &m); err != nil {
			failed++
			if m.GetType() == raftpb.MsgSnap {
				ack.RefusedSnapshots = append(ack.RefusedSnapshots, gm.GetGroup())
			}
			if firstErr == "" {
				firstErr = fmt.Sprintf("group %d: %v", gm.GetGroup(), err)
			}
			continue
		}
		ack.Accepted++
	}
	if failed > 0 {
		// Name the counts, not just the first failure: a firstErr-only
		// ack lets a batch that is half garbage look like a batch with
		// one bad frame, and the sender's readAcks path only logs the
		// string. The totals are what distinguish "one corrupt frame"
		// from "this peer is wedged".
		ack.Error = fmt.Sprintf("%s (%d of %d messages failed)",
			firstErr, failed, len(batch.GetMsgs()))
	}
	return ack, nil
}

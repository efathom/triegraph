package pd

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// leaderHintPrefix marks the leader address inside a redirect error, so a
// client can extract it without a second round trip.
const leaderHintPrefix = "pd-leader="

// LeaderHint extracts the leader address a redirect error carries.
func LeaderHint(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	msg := err.Error()
	i := strings.Index(msg, leaderHintPrefix)
	if i < 0 {
		return "", false
	}
	rest := msg[i+len(leaderHintPrefix):]
	if j := strings.IndexAny(rest, " )"); j >= 0 {
		rest = rest[:j]
	}
	if rest == "" {
		return "", false
	}
	return rest, true
}

// Server is the PD gRPC service.
type Server struct {
	rpc.UnimplementedPdServer
	n *Node
}

func NewServer(n *Node) *Server { return &Server{n: n} }

// requireLeader refuses on a follower and names the leader.
func (s *Server) requireLeader() error {
	lead := s.n.LeaderID()
	if lead == s.n.cfg.NodeID {
		return nil
	}
	if lead == 0 {
		return status.Error(codes.Unavailable, "pd: no leader elected yet")
	}
	addr := s.n.cfg.Peers[lead]
	return status.Errorf(codes.FailedPrecondition,
		"pd: not the leader; leader is node %d (%s%s)", lead, leaderHintPrefix, addr)
}

// Bootstrap seeds the directory. Idempotent: a retried startup returns the
// existing directory rather than an error.
func (s *Server) Bootstrap(ctx context.Context, req *rpc.BootstrapRequest) (*rpc.BootstrapResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if len(s.n.State().Directory().Partitions) > 0 {
		resp := directoryToResponse(s.n.State().Directory())
		return &rpc.BootstrapResponse{
			Stores: resp.GetStores(), Partitions: resp.GetPartitions(), Already: true,
		}, nil
	}
	if len(req.GetPartitions()) == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"pd: bootstrap needs at least one partition")
	}
	for _, sp := range req.GetStores() {
		st := pbToStore(sp)
		st.LastHeartbeat = s.n.now()
		b, err := EncodePutStore(st)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	for _, pp := range req.GetPartitions() {
		if pp.GetId() == 0 {
			return nil, status.Error(codes.InvalidArgument,
				"pd: partition id 0 is reserved for PD itself")
		}
		r := kv.VIDRange{Lo: pp.GetRangeLo(), Hi: pp.GetRangeHi()}
		if r.Empty() {
			// A caller that names no range means "the whole keyspace". A
			// bootstrap that left it empty would produce a directory
			// nothing routes through.
			r = kv.FullRange()
		}
		b, err := EncodePutPartition(PartitionMeta{
			ID: pp.GetId(), Voters: pp.GetVoters(), Learners: pp.GetLearners(),
			Leader: pp.GetLeader(), Range: r,
		})
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	// A bad bootstrap must fail at bootstrap. A directory that does not tile
	// the keyspace is not something a later operation repairs.
	if err := s.n.State().Directory().Coverage(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			"pd: the bootstrapped directory does not tile the keyspace: %v", err)
	}
	resp := directoryToResponse(s.n.State().Directory())
	return &rpc.BootstrapResponse{Stores: resp.GetStores(), Partitions: resp.GetPartitions()}, nil
}

// Tso leases timestamps.
func (s *Server) Tso(ctx context.Context, req *rpc.TsoRequest) (*rpc.TsoResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	n := req.GetCount()
	if n == 0 {
		return nil, status.Error(codes.InvalidArgument, "pd: count must be at least 1")
	}
	first, err := s.n.Tso(ctx, n)
	if err != nil {
		if errors.Is(err, ErrLeaseTooLarge) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, toStatus(err)
	}
	return &rpc.TsoResponse{First: first, Count: n}, nil
}

// StoreHeartbeat folds a store's telemetry in and returns its operators.
func (s *Server) StoreHeartbeat(ctx context.Context, req *rpc.StoreHeartbeatRequest) (*rpc.StoreHeartbeatResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	sp := req.GetStore()
	if sp.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pd: store id 0 is not valid")
	}
	// PD stamps the heartbeat with ITS clock. A store's own clock is not
	// evidence about that store's liveness.
	st := pbToStore(sp)
	st.LastHeartbeat = s.n.now()
	if pb := req.GetPartitionBytes(); len(pb) > 0 {
		st.PartitionBytes = pb
	}
	b, err := EncodePutStore(st)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := s.n.Propose(ctx, b); err != nil {
		return nil, toStatus(err)
	}
	for _, pp := range req.GetPartitions() {
		cur, ok := s.n.State().Directory().Partitions[pp.GetId()]
		if !ok || cur.Leader == pp.GetLeader() {
			continue
		}
		b, err := EncodePutPartition(PartitionMeta{
			ID: cur.ID, Voters: cur.Voters, Leader: pp.GetLeader(),
		})
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	// A partition the store reports that PD does not know about is a split
	// that has already happened on disk. PD records it rather than
	// second-guessing: the data has already moved, and a directory that
	// disagrees is the thing that is wrong.
	for _, pp := range req.GetPartitions() {
		if _, known := s.n.State().Directory().Partitions[pp.GetId()]; known {
			continue
		}
		parent, at, ok := s.n.State().Directory().splitParentOf(
			kv.VIDRange{Lo: pp.GetRangeLo(), Hi: pp.GetRangeHi()})
		if !ok {
			continue
		}
		b, err := EncodeApplySplit(parent, pp.GetId(), at)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}

	ops := s.n.operatorsFor(sp.GetId())
	// A split's new id is replicated BEFORE the operator leaves PD. If the
	// leader failed over in between, the successor would otherwise re-issue
	// the same id for a different split.
	for _, op := range ops {
		if op.GetKind() != rpc.Operator_SPLIT {
			continue
		}
		b, err := EncodeAllocPartitionID(op.GetNewPartitionId())
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	return &rpc.StoreHeartbeatResponse{Operators: ops}, nil
}

func (s *Server) GetDirectory(_ context.Context, _ *rpc.GetDirectoryRequest) (*rpc.GetDirectoryResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	return directoryToResponse(s.n.State().Directory()), nil
}

func directoryToResponse(d *Directory) *rpc.GetDirectoryResponse {
	out := &rpc.GetDirectoryResponse{}
	for _, st := range d.Stores {
		out.Stores = append(out.Stores, storeToPb(st))
	}
	for _, p := range d.Partitions {
		out.Partitions = append(out.Partitions, partitionToPb(p))
	}
	// Deterministic order, so a test comparing two responses compares
	// content rather than map iteration order.
	sort.Slice(out.Stores, func(i, j int) bool { return out.Stores[i].GetId() < out.Stores[j].GetId() })
	sort.Slice(out.Partitions, func(i, j int) bool { return out.Partitions[i].GetId() < out.Partitions[j].GetId() })
	return out
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	return status.Error(codes.Internal, fmt.Sprintf("pd: %v", err))
}

package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/index"
)

// MaxNeighboursPerVertex caps one vertex's expansion.
//
// A hub in a power-law graph has millions of edges; without a cap one
// request materialises all of them in the server's heap and then tries to
// put them in a 32 MiB frame. The cap is 1M vids = 8 MiB, comfortably
// inside the frame limit, and `truncated` tells the caller it happened.
const MaxNeighboursPerVertex = 1 << 20

// LocalStore is what the expansion server needs from a partition.
//
// An interface rather than *kv.Store so the server can be tested against
// fixed adjacency: standing up Badger to check that a truncated list is
// marked truncated is a slow way to test a boolean.
type LocalStore interface {
	AdjCursor(ts uint64, pid uint32, vid uint64, etype uint16, out bool) (index.Cursor, error)
	// LabelVertices lists a label's vertices in one partition, ascending,
	// as of readTs. Zero means latest, which is all an unmanaged store
	// can offer.
	LabelVertices(readTs uint64, pid uint32, label uint16) ([]uint64, error)
	// VertexExists reports whether the vertex stub (tag 0x04) is here. It
	// is the only row that says a vertex belongs to this partition at all.
	//
	// The three metadata reads below are as of ts; zero means latest.
	VertexExists(ts uint64, pid uint32, vid uint64) (bool, error)
	// VertexProp returns a property's stored bytes, still in
	// exec.EncodeValue's encoding. ok is false when it is unset.
	VertexProp(ts uint64, pid uint32, vid uint64, prop uint16) ([]byte, bool, error)
	// VertexHasLabel is a point lookup in the label index (tag 0x05).
	VertexHasLabel(ts uint64, pid uint32, vid uint64, label uint16) (bool, error)
	// PartitionCounters reads one partition's cardinality counters for the
	// cost model. The four maps are label id, edge-type id, out-source and
	// in-source counts; the scalar is the vertex population.
	PartitionCounters(pid uint32) (labels, etypes, outSrc, inSrc map[uint16]uint64,
		vertices uint64, err error)
	// Settle returns once a read of pid at ts here is final: nothing
	// stamped at or below ts can still apply, and no transaction that
	// could commit at or below ts still holds a lock. It is the read gate
	// every timestamped request passes before reading; see
	// cluster.Node.Settle.
	Settle(ctx context.Context, pid uint32, ts uint64) error
	// RowGet reads one raw row of pid as of ts; ok is false when absent.
	RowGet(ts uint64, pid uint32, key []byte) ([]byte, bool, error)
	// RowScan calls fn with every raw row of pid under prefix as of ts, in
	// key order, from the first key at or after seek (nil: the prefix's
	// start).
	RowScan(ts uint64, pid uint32, prefix, seek []byte, fn func(k, v []byte) error) error
}

// ReadGateTimeout bounds one partition's read gate: how long a read waits
// for the partition to settle at its timestamp.
//
// A live transaction's lock holds a partition back for up to its TTL (ten
// seconds by default), after which the waiting reader resolves it. Two and
// a half TTLs leaves room for that and for the resolution itself; a wait
// longer than that is a partition that cannot resolve (no quorum on it or
// on the transaction's primary), and the reader is told so -- retryably --
// rather than left waiting on a context that, for a Bolt session, never
// ends. Below MaxDeadline, the longest a unary RPC may run, so a remote
// read gate answers with its own error before the call's deadline does.
const ReadGateTimeout = 25 * time.Second

// ErrReadGateTimeout is a read that waited past ReadGateTimeout for its
// partition to settle. The read can be retried: the lock that held it
// back is resolved or expires.
var ErrReadGateTimeout = errors.New("read gate: the partition did not settle in time; a transaction's lock is holding it back; retry")

// settle passes pid's read gate at ts, server side: the querying node does
// not host pid and cannot settle it. Zero (unmanaged, or latest) settles
// nothing.
//
// Bounded by ReadGateTimeout, or the call's own deadline if that comes
// first. The status code says what a caller may do: a timeout is
// DeadlineExceeded and carries ReadGateReason, which FromWire turns back
// into ErrReadGateTimeout on the calling node; anything else is Unavailable --
// either way retryable, and never Internal, which would read as a broken
// store.
func (s *ExpansionService) settle(ctx context.Context, pid uint32, ts uint64) error {
	if ts == 0 {
		return nil
	}
	gctx, cancel := context.WithTimeout(ctx, ReadGateTimeout)
	defer cancel()
	err := s.local.Settle(gctx, pid, ts)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded):
		return readGateStatus(fmt.Sprintf("rpc: partition %d at %d: %v: %v",
			pid, ts, ErrReadGateTimeout, err))
	default:
		return status.Errorf(codes.Unavailable, "rpc: settle partition %d at %d: %v", pid, ts, err)
	}
}

// ExpansionService answers adjacency requests from remote queries
// (spec §8.6).
//
// Named Service rather than Server because protoc-gen-go-grpc already owns
// the name ExpansionServer for the generated interface.
type ExpansionService struct {
	UnimplementedExpansionServer
	local LocalStore
}

func NewExpansionService(s LocalStore) *ExpansionService {
	return &ExpansionService{local: s}
}

// ExpandBatch answers many vertices at once — the §8.6 shape.
func (s *ExpansionService) ExpandBatch(ctx context.Context, req *ExpandBatchRequest) (*ExpandBatchResponse, error) {
	if len(req.GetEtypes()) == 0 {
		// Refused, not widened. "No edge types" would otherwise mean "scan
		// every type", which turns a bounded expansion into a full
		// adjacency read of the vertex.
		return nil, status.Error(codes.InvalidArgument,
			"rpc: expansion needs at least one edge type")
	}
	limit := int(req.GetLimitPerVertex())
	if limit <= 0 || limit > MaxNeighboursPerVertex {
		limit = MaxNeighboursPerVertex
	}
	if err := s.settle(ctx, req.GetPid(), req.GetReadTs()); err != nil {
		return nil, err
	}

	out := &ExpandBatchResponse{Expansions: make([]*VertexExpansion, 0, len(req.GetVids()))}
	for _, vid := range req.GetVids() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ns, truncated, err := s.neighbours(req, vid, limit)
		if err != nil {
			// A read failure is reported, never returned as an empty
			// expansion: an empty expansion is a valid answer, and a caller
			// that received one would silently drop rows.
			return nil, status.Errorf(codes.Internal,
				"rpc: expand partition %d vertex %d: %v", req.GetPid(), vid, err)
		}
		// A vertex with no neighbours still gets an entry. Its absence
		// would be indistinguishable from a dropped response.
		out.Expansions = append(out.Expansions, &VertexExpansion{
			Vid: vid, Neighbours: ns, Truncated: truncated,
		})
	}
	return out, nil
}

// neighbours merges one vertex's cursors across edge types.
func (s *ExpansionService) neighbours(req *ExpandBatchRequest, vid uint64, limit int) ([]uint64, bool, error) {
	cs := make([]index.Cursor, 0, len(req.GetEtypes()))
	for _, et := range req.GetEtypes() {
		// The caller's read timestamp, not "latest": every partition in
		// one traversal reads the same moment, which is the whole point.
		c, err := s.local.AdjCursor(req.GetReadTs(), req.GetPid(), vid, uint16(et), req.GetOut())
		if err != nil {
			index.CloseAll(cs)
			return nil, false, err
		}
		cs = append(cs, c)
	}
	merged := index.MergeN(cs)
	defer merged.Close()

	// A FRESH cursor is already positioned on its first key, so this drains
	// with AtEnd/Key/Next. `for merged.Next()` would silently drop every
	// vertex's first neighbour — see index.Cursor's contract.
	var ns []uint64
	for !merged.AtEnd() {
		if len(ns) == limit {
			return ns, true, nil
		}
		ns = append(ns, merged.Key())
		merged.Next()
	}
	if err := merged.Err(); err != nil {
		return nil, false, err
	}
	return ns, false, nil
}

// Expand serves one cursor over a stream.
func (s *ExpansionService) Expand(stream Expansion_ExpandServer) error {
	var (
		cur  index.Cursor
		open bool
	)
	defer func() {
		if cur != nil {
			cur.Close()
		}
	}()

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil // the client closed the cursor
		}
		if err != nil {
			return err
		}
		// The context dies with the client. Without this check a vanished
		// client leaves a Badger iterator open, and iterators pin SSTs.
		if err := stream.Context().Err(); err != nil {
			return err
		}

		switch r := req.GetReq().(type) {
		case *ExpandRequest_Open:
			if open {
				return status.Error(codes.InvalidArgument,
					"rpc: a cursor stream may be opened once")
			}
			cur, err = s.openCursor(stream.Context(), r.Open)
			if err != nil {
				return err
			}
			open = true
			// No Next() here. A fresh cursor is ALREADY on its first key —
			// advancing would drop the first neighbour of every vertex this
			// stream ever serves.
		case *ExpandRequest_Seek:
			if !open {
				return status.Error(codes.FailedPrecondition, "rpc: cursor is not open")
			}
			cur.Seek(r.Seek)
		case *ExpandRequest_Next:
			if !open {
				return status.Error(codes.FailedPrecondition, "rpc: cursor is not open")
			}
			cur.Next()
		default:
			return status.Error(codes.InvalidArgument, "rpc: unrecognised expansion request")
		}

		resp := &ExpandResponse{AtEnd: cur.AtEnd()}
		if !cur.AtEnd() {
			resp.Key = cur.Key()
		}
		if err := cur.Err(); err != nil {
			// Reported alongside at_end, never instead of a key. A cursor
			// that failed must not be mistaken for one that finished.
			resp.Error = err.Error()
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func (s *ExpansionService) openCursor(ctx context.Context, o *OpenCursor) (index.Cursor, error) {
	if len(o.GetEtypes()) == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"rpc: expansion needs at least one edge type")
	}
	if err := s.settle(ctx, o.GetPid(), o.GetReadTs()); err != nil {
		return nil, err
	}
	cs := make([]index.Cursor, 0, len(o.GetEtypes()))
	for _, et := range o.GetEtypes() {
		// At the caller's read timestamp, like ExpandBatch: a cursor read at
		// latest would let one hop of a traversal see a different moment
		// from the rest.
		c, err := s.local.AdjCursor(o.GetReadTs(), o.GetPid(), o.GetVid(), uint16(et), o.GetOut())
		if err != nil {
			index.CloseAll(cs)
			return nil, status.Errorf(codes.Internal, "rpc: open cursor: %v", err)
		}
		cs = append(cs, c)
	}
	return index.MergeN(cs), nil
}

// ScanLabel lists a label's vertices in one partition.
//
// An anchor scan has no vertex to route by, so the caller asks every
// partition and unions the answers. A failure is reported rather than
// returned as an empty list: an empty scan is a valid answer, and a caller
// that took one would silently drop every row anchored in this partition.
func (s *ExpansionService) ScanLabel(ctx context.Context, req *ScanLabelRequest) (*ScanLabelResponse, error) {
	if req.GetLabel() == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"rpc: a scan needs a label; an unlabelled scan has no index to drive it")
	}
	if err := s.settle(ctx, req.GetPid(), req.GetReadTs()); err != nil {
		return nil, err
	}
	vids, err := s.local.LabelVertices(req.GetReadTs(), req.GetPid(), uint16(req.GetLabel()))
	if err != nil {
		return nil, status.Errorf(codes.Internal,
			"rpc: scan label %d in partition %d: %v", req.GetLabel(), req.GetPid(), err)
	}
	return &ScanLabelResponse{Vids: vids}, nil
}

// PartitionStats returns one partition's counters for a remote cost model.
//
// Raw counts, never derived ratios: counts add across partitions and ratios
// do not, so the caller sums these and computes average degrees once over
// the whole. See the message comment in proto/expand.proto.
//
// An error travels in the response rather than as a gRPC status, matching
// ScanLabel. Zero counters are a legitimate answer for an empty partition,
// so a failure that arrived as one would not merely be missing — it would
// make an unreadable partition look like the cheapest thing in the cluster
// to anchor a query on.
func (s *ExpansionService) PartitionStats(_ context.Context, req *PartitionStatsRequest) (*PartitionStatsResponse, error) {
	labels, etypes, outSrc, inSrc, vertices, err := s.local.PartitionCounters(req.GetPid())
	if err != nil {
		return &PartitionStatsResponse{Error: err.Error()}, nil
	}
	return &PartitionStatsResponse{
		LabelCounts:     widen(labels),
		EtypeCounts:     widen(etypes),
		OutSourceCounts: widen(outSrc),
		InSourceCounts:  widen(inSrc),
		Vertices:        vertices,
	}, nil
}

// widen converts a uint16-keyed counter map to the uint32 keys a protobuf
// map requires — proto3 has no uint16 key type.
func widen(m map[uint16]uint64) map[uint32]uint64 {
	if len(m) == 0 {
		return nil
	}
	out := make(map[uint32]uint64, len(m))
	for k, v := range m {
		out[uint32(k)] = v
	}
	return out
}

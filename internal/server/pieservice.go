package server

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

// PieService is a node's gRPC surface for PIE runs.
//
// It owns no run state: Runs does. That split keeps a run's lifetime decided
// in one place and leaves this a routing shim, the same shape
// rpc.ExpansionService has over cluster.Node — every handler here either
// starts a run, ends one, or hands a request to the server belonging to the
// run named in it.
type PieService struct {
	rpc.UnimplementedPieServer

	cn   *cluster.Node
	runs *Runs
	// safe, once set, pins a run's timestamp against this node's discard
	// point. See pinReads.
	safe atomic.Pointer[SafePoint]
}

// pinReads makes every run hold back the discard point safe decides, as a
// query does, for as long as its fragments read at their timestamp.
func (s *PieService) pinReads(safe *SafePoint) { s.safe.Store(safe) }

func NewPieService(cn *cluster.Node, runs *Runs) *PieService {
	return &PieService{cn: cn, runs: runs}
}

// maxCollectTopK bounds a top-k request. The proto's int64 is narrowed to an
// int here, and a k larger than any plausible LIMIT is refused rather than
// converted: a top-k the size of the graph is a full collect that has learnt
// to say "limit", and the caller should ask for one honestly.
const maxCollectTopK = 1 << 20

// StartRun opens a fragment for every partition this node hosts and launches
// their superstep loops.
//
// It returns as soon as the loops are running. The run does not advance
// through this call — it advances through the barrier — so a StartRun that
// blocked until the run finished would hold a server goroutine for the whole
// computation and give the coordinator nothing it could not get from Collect.
func (s *PieService) StartRun(ctx context.Context, req *rpc.StartRunRequest) (*rpc.StartRunResponse, error) {
	runID := req.GetRunId()
	if runID == "" {
		return nil, status.Error(codes.InvalidArgument, "pie: a run needs an id")
	}
	if req.GetTsRead() == 0 {
		// OpenFragment refuses this too, but refusing here names the run
		// rather than one arbitrary partition of it.
		return nil, status.Errorf(codes.InvalidArgument,
			"pie: run %q started without a read timestamp", runID)
	}

	build, err := Lookup(req.GetAlgorithm(), req.GetVersion())
	if err != nil {
		// FailedPrecondition, not NotFound: the coordinator asked for
		// something this node cannot do, and the fix is to look at what is
		// deployed rather than to retry.
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}

	topo, err := newRunTopology(req.GetTopology())
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "pie: run %q: %v", runID, err)
	}
	all := topo.partitions()
	mine := toPartitions(req.GetPartitions())

	// The coordinator's own node is the only one that settles the barrier;
	// every other node passes no participants and its server refuses to,
	// which turns a wiring mistake into an error instead of a run that waits
	// out its deadline against a node that was never going to answer.
	var participants []pie.PartitionID
	if req.GetCoordinatorNode() == s.cn.ID() {
		participants = all
	}

	coord, err := s.dial(pie.NodeID(req.GetCoordinatorNode()))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable,
			"pie: run %q: dialling coordinator node %d: %v", runID, req.GetCoordinatorNode(), err)
	}

	// Pinned before the first fragment opens; let go when the last is done.
	release := func() {}
	if safe := s.safe.Load(); safe != nil {
		release = safe.Register(req.GetTsRead())
	}
	err = s.runs.Start(runID, participants, func(local *PieServer) (map[pie.PartitionID]Runner, error) {
		runners := make(map[pie.PartitionID]Runner, len(mine))
		var opened []func()
		for _, pid := range mine {
			// The cursor source must be told which edge types to read. A nil
			// list is not "every type" — it is a cursor that yields nothing,
			// so every fragment would see an edgeless graph, every boundary
			// message would go unsent, and the run would converge in one
			// superstep to each partition's own local answer. That failure is
			// completely silent: the values come back, they are just wrong.
			etypes, err := s.edgeTypes(pid)
			if err != nil {
				for _, closeSrc := range opened {
					closeSrc()
				}
				return nil, fmt.Errorf("reading edge types of partition %d: %w", pid, err)
			}
			// At the fragment's own timestamp: the adjacency a superstep
			// walks and the vertices it starts from are one snapshot.
			src := exec.NewKVCursorSource(s.cn.Store(), FragmentTS(s.cn, req.GetTsRead()), uint32(pid), etypes)
			opened = append(opened, src.Close)
			frag, err := OpenFragment(ctx, s.cn, src, pid, req.GetTsRead(), topo)
			if err != nil {
				for _, closeSrc := range opened {
					closeSrc()
				}
				return nil, fmt.Errorf("opening partition %d: %w", pid, err)
			}
			r, err := build(RunConfig{
				RunID: runID, Params: req.GetParams(), Frag: frag, Self: pid, All: all,
				Place: topo, Dial: s.dial, LocalServer: local, Coordinator: coord,
				MaxSupersteps: req.GetMaxSupersteps(),
			})
			if err != nil {
				for _, closeSrc := range opened {
					closeSrc()
				}
				return nil, fmt.Errorf("building partition %d: %w", pid, err)
			}
			runners[pid] = r
		}
		return runners, nil
	})
	if err != nil {
		release()
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	go func() {
		// Returns once every fragment has; at once if the run has already
		// been ended, which waits for them itself.
		_ = s.runs.Wait(context.Background(), runID)
		release()
	}()
	return &rpc.StartRunResponse{}, nil
}

// Collect streams one fragment's final values home.
func (s *PieService) Collect(req *rpc.CollectRequest, stream rpc.Pie_CollectServer) error {
	s.runs.Touch(req.GetRunId())
	// Wait for this node's fragments before reading their answer.
	//
	// The coordinator's own fragments return the moment the barrier releases
	// them; a fragment on another node returns when ITS AwaitRelease response
	// arrives, which is strictly later. So a collect that refused a run still
	// in flight would fail on every multi-node run, every time, purely on the
	// order the release reaches people. Waiting here is bounded by this
	// stream's deadline — Collect is deliberately not exempt from the
	// deadline rule, so a run that never ends fails rather than pinning a
	// server goroutine.
	if err := s.runs.Wait(stream.Context(), req.GetRunId()); err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	pid := pie.PartitionID(req.GetPartition())
	var verts []uint64
	var vals [][]byte
	var err error
	if k := req.GetTopK(); k > 0 {
		// EACH fragment returns k, never a share of it: the global top-k is
		// contained in the union of per-fragment top-k sets only when every
		// fragment offers k.
		if k > maxCollectTopK {
			return status.Errorf(codes.InvalidArgument,
				"pie: top_k is %d, above the %d cap; a top-k that large is a full collect wearing a limit",
				k, maxCollectTopK)
		}
		verts, vals, err = s.runs.TopKValues(req.GetRunId(), pid, int(k), req.GetTopKDesc())
	} else {
		verts, vals, err = s.runs.Values(req.GetRunId(), pid)
	}
	if err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	msgs, _ := s.runs.Messages(req.GetRunId())
	steps, _ := s.runs.Supersteps(req.GetRunId())
	// Chunked so one partition's answer is not one enormous frame: a value
	// map has an entry per owned vertex, and the 32 MiB cap is a cliff rather
	// than a slope.
	const chunk = 4096
	for i := 0; i < len(verts); i += chunk {
		end := min(i+chunk, len(verts))
		if err := stream.Send(&rpc.CollectChunk{
			Vertices: verts[i:end], Values: vals[i:end],
			Messages: int64(msgs), Supersteps: steps,
		}); err != nil {
			return err
		}
	}
	if len(verts) == 0 {
		// A partition that owns nothing still has to report its totals, and
		// a stream with no chunks carries none. This is not a corner case: a
		// BFS whose source is elsewhere leaves most partitions empty.
		return stream.Send(&rpc.CollectChunk{Messages: int64(msgs), Supersteps: steps})
	}
	return nil
}

// EndRun frees a run's fragments, state and inbox on this node.
func (s *PieService) EndRun(ctx context.Context, req *rpc.EndRunRequest) (*rpc.EndRunResponse, error) {
	s.runs.End(req.GetRunId())
	return &rpc.EndRunResponse{}, nil
}

// Deliver, Report and AwaitRelease route into the server belonging to the run
// named in the request.
//
// A request for a run this node is not holding is REFUSED, not accepted into
// a freshly made one. Accepting it would report success for a message nobody
// will ever read, which is the one thing a delivery must never do.
func (s *PieService) Deliver(ctx context.Context, req *rpc.DeliverRequest) (*rpc.DeliverResponse, error) {
	srv, err := s.serverFor(req.GetRunId())
	if err != nil {
		return nil, err
	}
	return srv.Deliver(ctx, req)
}

func (s *PieService) Report(ctx context.Context, req *rpc.ReportRequest) (*rpc.ReportResponse, error) {
	srv, err := s.serverFor(req.GetRunId())
	if err != nil {
		return nil, err
	}
	return srv.Report(ctx, req)
}

func (s *PieService) AwaitRelease(ctx context.Context, req *rpc.ReleaseRequest) (*rpc.ReleaseResponse, error) {
	srv, err := s.serverFor(req.GetRunId())
	if err != nil {
		return nil, err
	}
	return srv.AwaitRelease(ctx, req)
}

// edgeTypes lists the edge types a partition actually holds, ascending.
//
// From the partition's own counters rather than the catalog: a type the
// catalog knows about but this partition has no edges for costs an empty
// cursor per vertex, and a type the catalog has forgotten would be missed
// entirely. Ascending so a run is reproducible — the cursor source merges in
// the order it is given.
func (s *PieService) edgeTypes(pid pie.PartitionID) ([]uint16, error) {
	_, etypes, _, _, _, err := s.cn.PartitionCounters(uint32(pid))
	if err != nil {
		return nil, err
	}
	out := make([]uint16, 0, len(etypes))
	for et := range etypes {
		out = append(out, et)
	}
	slices.Sort(out)
	return out, nil
}

func (s *PieService) serverFor(runID string) (*PieServer, error) {
	srv, ok := s.runs.Server(runID)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition,
			"pie: this node is not holding run %q", runID)
	}
	// Any traffic for a run is evidence its coordinator is still alive, which
	// is what keeps the reaper away from it.
	s.runs.Touch(runID)
	return srv, nil
}

// dial opens a fragment's client to a node, short-circuiting this one.
//
// rpc.Registry refuses to dial self by design, so the self case is not an
// optimisation to add later — without it the coordinator's own fragments
// cannot reach the coordinator's own barrier at all, and every real run has
// at least one of those.
func (s *PieService) dial(node pie.NodeID) (PiePeer, error) {
	if uint64(node) == s.cn.ID() {
		return &localPiePeer{svc: s}, nil
	}
	p, err := s.cn.Peers().Peer(uint64(node))
	if err != nil {
		return nil, err
	}
	return p.Pie(), nil
}

func toPartitions(ids []uint32) []pie.PartitionID {
	out := make([]pie.PartitionID, len(ids))
	for i, id := range ids {
		out[i] = pie.PartitionID(id)
	}
	return out
}

// runTopology is one run's frozen view of the world: which partition owns a
// vertex, and which node serves that partition.
//
// It answers BOTH questions from the same snapshot, and that is why it is one
// type rather than two. A fragment resolving ownership against one view and
// placement against another can route a boundary message to the node that no
// longer serves the partition it decided owns the vertex — and the message is
// not lost loudly, it is delivered to a fragment that does not own the vertex
// and dropped by the frag.Owns check on the far side.
type runTopology struct {
	// byPartition is sorted by partition id, so a scan is deterministic and
	// the ranges can be checked for overlap once at construction.
	entries []topologyEntry
}

type topologyEntry struct {
	pid  pie.PartitionID
	node pie.NodeID
	rng  kv.VIDRange
}

func newRunTopology(pb []*rpc.PartitionTopology) (*runTopology, error) {
	if len(pb) == 0 {
		return nil, fmt.Errorf("a run needs a topology; without one no fragment can resolve a boundary vertex")
	}
	t := &runTopology{entries: make([]topologyEntry, 0, len(pb))}
	for _, e := range pb {
		if e.GetRangeHi() <= e.GetRangeLo() {
			// An empty range owns nothing, so a vertex routed to it would
			// resolve to a partition that cannot hold it. Refusing here is
			// the difference between a startup error and a boundary edge
			// silently dropped every superstep.
			return nil, fmt.Errorf("partition %d has an empty vertex range [%d,%d)",
				e.GetPartition(), e.GetRangeLo(), e.GetRangeHi())
		}
		t.entries = append(t.entries, topologyEntry{
			pid:  pie.PartitionID(e.GetPartition()),
			node: pie.NodeID(e.GetNode()),
			rng:  kv.VIDRange{Lo: e.GetRangeLo(), Hi: e.GetRangeHi()},
		})
	}
	slices.SortFunc(t.entries, func(a, b topologyEntry) int {
		return int(a.pid) - int(b.pid)
	})
	return t, nil
}

func (t *runTopology) partitions() []pie.PartitionID {
	out := make([]pie.PartitionID, len(t.entries))
	for i, e := range t.entries {
		out[i] = e.pid
	}
	return out
}

// OwnerOf resolves a vertex to the partition whose range contains it.
//
// A miss is an ERROR, never a plausible partition: pie.FragmentView has no
// third state for "unknown", and a fragment that guessed would ship a
// boundary message to a partition that does not own the vertex, where it is
// dropped by the Owns check with nothing reported anywhere.
func (t *runTopology) OwnerOf(vid uint64) (pie.PartitionID, error) {
	for _, e := range t.entries {
		if e.rng.Contains(vid) {
			return e.pid, nil
		}
	}
	return 0, fmt.Errorf("pie: no partition in this run owns vertex %d", vid)
}

// NodeFor answers pie.Placement from the same snapshot.
func (t *runTopology) NodeFor(pid pie.PartitionID) (pie.NodeID, error) {
	for _, e := range t.entries {
		if e.pid == pid {
			return e.node, nil
		}
	}
	return 0, fmt.Errorf("%w: partition %d", pie.ErrNoPlacement, pid)
}

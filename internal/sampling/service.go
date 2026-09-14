package sampling

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/rpc"
)

// PeerFunc returns the sampling stub for another node, for hops over
// partitions this node does not hold.
type PeerFunc func(node uint64) (rpc.SamplingClient, error)

// Options configures the service on one node.
type Options struct {
	Self     uint64
	MaxDraws int64 // 0 means 4M: four 1024×[25,10] mini-batches in flight
	// Peer is the fan-out to other nodes. nil means none: a hop over a
	// partition this node does not hold fails UNAVAILABLE.
	Peer PeerFunc
	// Features and Deltas are the feature and delta sources; nil makes
	// their RPCs UNIMPLEMENTED and leaves sample blocks without refs.
	Features FeatureSource
	Deltas   DeltaSource
}

// FeatureSource and DeltaSource are defined by the feature and delta
// tasks. Declared here so Options compiles before then.
type FeatureSource interface{}
type DeltaSource interface{}

// Service implements rpc.SamplingServer.
//
// The gRPC server it registers on lives inside cluster.Open, which starts
// serving before it returns, so the service must exist before the things
// it samples from (Serving needs the opened cluster node). Hence Bind:
// register unbound, bind once the node is up. An RPC that arrives in
// between is UNAVAILABLE, not wrong.
type Service struct {
	rpc.UnimplementedSamplingServer
	opts  Options
	quota *Quota

	mu     sync.RWMutex
	local  Local
	router Router
}

func NewService(local Local, router Router, opts Options) *Service {
	if opts.MaxDraws <= 0 {
		opts.MaxDraws = 4 << 20
	}
	return &Service{local: local, router: router, opts: opts, quota: NewQuota(opts.MaxDraws)}
}

// Bind attaches the local sampler, router and peer fan-out. The features
// and deltas sources stay as constructed: they are Options, not bindings.
func (s *Service) Bind(local Local, router Router, peer PeerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.local, s.router = local, router
	s.opts.Peer = peer
}

// Register puts the service on g.
func (s *Service) Register(g *grpc.Server) { rpc.RegisterSamplingServer(g, s) }

func (s *Service) String() string { return fmt.Sprintf("sampling.Service(node %d)", s.opts.Self) }

// bound returns the local sampler and router, or UNAVAILABLE before Bind.
func (s *Service) bound() (Local, Router, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.local == nil || s.router == nil {
		return nil, nil, status.Error(codes.Unavailable, "sampling: service not bound to a node yet")
	}
	return s.local, s.router, nil
}

func (s *Service) peer() PeerFunc {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.opts.Peer
}

// cost is the draw budget a request needs: seeds × Π fan-out, capped so a
// pathological fan-out cannot overflow into a small number.
func cost(seeds int, fanout []uint32) int64 {
	const maxCost = 1 << 40
	c := int64(seeds)
	for _, k := range fanout {
		if k == 0 || c > maxCost/int64(k) {
			return maxCost
		}
		c *= int64(k)
	}
	return c
}

func (s *Service) SampleNeighbors(req *rpc.SampleRequest, stream rpc.Sampling_SampleNeighborsServer) error {
	ctx := stream.Context()
	if len(req.GetSeeds()) == 0 || len(req.GetFanout()) == 0 {
		return status.Error(codes.InvalidArgument, "sampling: seeds and fanout are required")
	}
	if len(req.GetFanout()) > 255 {
		return status.Error(codes.InvalidArgument, "sampling: at most 255 hops")
	}
	for _, k := range req.GetFanout() {
		if k == 0 {
			return status.Error(codes.InvalidArgument, "sampling: a fan-out of 0 samples nothing")
		}
	}
	local, router, err := s.bound()
	if err != nil {
		return err
	}
	release, err := s.quota.Acquire(ctx, cost(len(req.GetSeeds()), req.GetFanout()))
	if err != nil {
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	defer release()

	etypes := toEtypes(req.GetEtypes())
	frontier, seedOf := dedupSeeds(req.GetSeeds())
	for hop, k := range req.GetFanout() {
		p := HopParams{K: int(k), Policy: req.GetPolicy(), WithReplacement: req.GetWithReplacement(),
			Hop: uint8(hop), RNGSeed: req.GetSeed()}
		edges, snaps, err := s.sampleAcross(ctx, local, router, frontier, seedOf, etypes, p, req.GetTs())
		if err != nil {
			return err
		}
		block := &rpc.SampleBlock{
			Hop: uint32(hop), Edges: EncodeEdges(edges, false), Frontier: EncodeVIDs(frontier),
			Snapshots: snaps,
		}
		if err := stream.Send(block); err != nil {
			return err
		}
		frontier, seedOf = nextFrontier(edges)
		if len(frontier) == 0 {
			break
		}
	}
	return nil
}

// hopResult is one partition's share of a hop.
type hopResult struct {
	edges []Edge
	ts    uint64
}

// sampleAcross runs one hop over every partition the frontier touches,
// local ones in this process and the rest over SampleHop, concurrently.
// Edges come back ordered by partition then draw order, so a replay
// yields byte-identical blocks whichever goroutine finished first.
func (s *Service) sampleAcross(ctx context.Context, local Local, router Router, frontier, seedOf []uint64,
	etypes []uint16, p HopParams, wantTS uint64) ([]Edge, []*rpc.PartitionSnapshot, error) {

	buckets, _ := bucketFrontier(ctx, router, frontier, seedOf)
	var (
		mu      sync.Mutex
		results = map[uint32]hopResult{}
		wg      sync.WaitGroup
		first   error
	)
	fail := func(err error) {
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
	}
	for pid, b := range buckets {
		wg.Add(1)
		go func(pid uint32, b *bucket) {
			defer wg.Done()
			var got []Edge
			var ts uint64
			var err error
			if local.Hosts(pid) {
				got, ts, err = s.hopLocal(ctx, local, pid, b.frontier, b.seedOf, etypes, p)
			} else {
				got, ts, err = s.hopRemote(ctx, router, pid, b.frontier, b.seedOf, etypes, p)
			}
			if err != nil {
				fail(err)
				return
			}
			if wantTS > ts {
				fail(status.Errorf(codes.FailedPrecondition,
					"sampling: partition %d's snapshot is at %d, older than the %d asked; call RefreshSnapshot",
					pid, ts, wantTS))
				return
			}
			mu.Lock()
			results[pid] = hopResult{edges: got, ts: ts}
			mu.Unlock()
		}(pid, b)
	}
	wg.Wait()
	if first != nil {
		return nil, nil, first
	}
	pids := make([]uint32, 0, len(results))
	for pid := range results {
		pids = append(pids, pid)
	}
	slices.Sort(pids)
	var edges []Edge
	snaps := make([]*rpc.PartitionSnapshot, 0, len(pids))
	for _, pid := range pids {
		r := results[pid]
		edges = append(edges, r.edges...)
		snaps = append(snaps, &rpc.PartitionSnapshot{PartitionId: pid, SnapshotTs: r.ts})
	}
	return edges, snaps, nil
}

// hopLocal samples one partition held here. The edge type is stamped only
// when the request named exactly one: a sampler over several types does
// not say which type each neighbour came through, and stamping a guess
// would be a wrong answer rather than a missing one.
func (s *Service) hopLocal(ctx context.Context, local Local, pid uint32, frontier, seedOf []uint64,
	etypes []uint16, p HopParams) ([]Edge, uint64, error) {
	smp, ts, err := local.Open(ctx, pid, etypes)
	if err != nil {
		return nil, 0, status.Error(codes.Unavailable, err.Error())
	}
	defer smp.Close()
	edges := sampleHop(smp, pid, frontier, seedOf, p)
	if len(etypes) == 1 {
		for i := range edges {
			edges[i].EType = etypes[0]
		}
	}
	return edges, ts, nil
}

// hopRemote asks the node serving pid for one hop. One retry after a
// directory refresh: a split between routing and asking moves the
// partition, and the first node says NOT_FOUND.
func (s *Service) hopRemote(ctx context.Context, router Router, pid uint32, frontier, seedOf []uint64,
	etypes []uint16, p HopParams) ([]Edge, uint64, error) {
	peer := s.peer()
	if peer == nil {
		return nil, 0, status.Errorf(codes.Unavailable,
			"sampling: partition %d is not hosted on node %d and no fan-out is configured", pid, s.opts.Self)
	}
	req := &rpc.HopRequest{
		PartitionId: pid, Frontier: EncodeVIDs(frontier), SeedOf: EncodeVIDs(seedOf),
		K: uint32(p.K), Policy: p.Policy, WithReplacement: p.WithReplacement,
		RngSeed: p.RNGSeed, Hop: uint32(p.Hop),
	}
	for _, e := range etypes {
		req.Etypes = append(req.Etypes, uint32(e))
	}
	for attempt := 0; ; attempt++ {
		node, err := router.Serve(ctx, pid)
		if err != nil {
			return nil, 0, status.Error(codes.Unavailable, err.Error())
		}
		if node == s.opts.Self {
			// The directory says we hold it and Hosts says we do not: the
			// group is not up here yet (a learner still catching up, a
			// split still applying). Nothing else can serve it either.
			return nil, 0, status.Errorf(codes.Unavailable,
				"sampling: partition %d is routed to this node but not open here yet", pid)
		}
		cl, err := peer(node)
		if err != nil {
			return nil, 0, status.Error(codes.Unavailable, err.Error())
		}
		resp, err := cl.SampleHop(ctx, req)
		if err == nil {
			edges, derr := DecodeEdges(resp.GetEdges())
			if derr != nil {
				return nil, 0, status.Error(codes.Internal, derr.Error())
			}
			return edges, resp.GetSnapshotTs(), nil
		}
		if status.Code(err) != codes.NotFound || attempt == 1 {
			return nil, 0, err
		}
		router.Invalidate()
	}
}

// dedupSeeds is the hop-0 frontier: the distinct seeds, ascending, each
// its own seed.
func dedupSeeds(seeds []uint64) (frontier, seedOf []uint64) {
	frontier = slices.Clone(seeds)
	slices.Sort(frontier)
	frontier = slices.Compact(frontier)
	return frontier, slices.Clone(frontier)
}

// nextFrontier is the distinct dsts of a hop, ascending, each with the
// seed it descends from: the first seed that reached it, in draw order.
func nextFrontier(edges []Edge) (frontier, seedOf []uint64) {
	if len(edges) == 0 {
		return nil, nil
	}
	type reach struct{ dst, seed uint64 }
	rs := make([]reach, len(edges))
	for i, e := range edges {
		rs[i] = reach{e.Dst, e.Seed}
	}
	slices.SortStableFunc(rs, func(a, b reach) int {
		switch {
		case a.dst < b.dst:
			return -1
		case a.dst > b.dst:
			return 1
		}
		return 0
	})
	for _, r := range rs {
		if len(frontier) > 0 && frontier[len(frontier)-1] == r.dst {
			continue
		}
		frontier = append(frontier, r.dst)
		seedOf = append(seedOf, r.seed)
	}
	return frontier, seedOf
}

func toEtypes(in []uint32) []uint16 {
	if len(in) == 0 {
		return nil
	}
	out := make([]uint16, len(in))
	for i, e := range in {
		out[i] = uint16(e)
	}
	return out
}

// SampleHop serves one hop over one local partition for a peer.
func (s *Service) SampleHop(ctx context.Context, req *rpc.HopRequest) (*rpc.HopResponse, error) {
	local, _, err := s.bound()
	if err != nil {
		return nil, err
	}
	pid := req.GetPartitionId()
	if !local.Hosts(pid) {
		return nil, status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d", pid, s.opts.Self)
	}
	frontier, err := DecodeVIDs(req.GetFrontier())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	seedOf, err := DecodeVIDs(req.GetSeedOf())
	if err != nil || len(seedOf) != len(frontier) {
		return nil, status.Error(codes.InvalidArgument, "sampling: seed_of must parallel frontier")
	}
	if req.GetK() == 0 || req.GetHop() > 255 {
		return nil, status.Error(codes.InvalidArgument, "sampling: k must be positive and hop at most 255")
	}
	release, err := s.quota.Acquire(ctx, cost(len(frontier), []uint32{req.GetK()}))
	if err != nil {
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	}
	defer release()
	p := HopParams{K: int(req.GetK()), Policy: req.GetPolicy(), WithReplacement: req.GetWithReplacement(),
		Hop: uint8(req.GetHop()), RNGSeed: req.GetRngSeed()}
	edges, ts, err := s.hopLocal(ctx, local, pid, frontier, seedOf, toEtypes(req.GetEtypes()), p)
	if err != nil {
		return nil, err
	}
	return &rpc.HopResponse{Edges: EncodeEdges(edges, false), SnapshotTs: ts}, nil
}

// Refresher is what RefreshSnapshot needs from Local; *server.Serving has it.
type Refresher interface {
	Refresh(ctx context.Context, pid uint32) (uint64, error)
}

func (s *Service) RefreshSnapshot(ctx context.Context, req *rpc.RefreshRequest) (*rpc.RefreshResponse, error) {
	local, _, err := s.bound()
	if err != nil {
		return nil, err
	}
	r, ok := local.(Refresher)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "sampling: this node cannot rebuild snapshots")
	}
	if !local.Hosts(req.GetPartitionId()) {
		return nil, status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d",
			req.GetPartitionId(), s.opts.Self)
	}
	ts, err := r.Refresh(ctx, req.GetPartitionId())
	if err != nil {
		// Rate limited: the current timestamp still travels, so the
		// caller can decide whether it is fresh enough after all.
		return &rpc.RefreshResponse{SnapshotTs: ts}, status.Error(codes.ResourceExhausted, err.Error())
	}
	return &rpc.RefreshResponse{SnapshotTs: ts}, nil
}

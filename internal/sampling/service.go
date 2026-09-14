package sampling

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/deltas"
	"triegraph/internal/rpc"
)

// PeerFunc returns the sampling stub for another node, for hops over
// partitions this node does not hold.
type PeerFunc func(node uint64) (rpc.SamplingClient, error)

// Options configures the service on one node.
type Options struct {
	Self     uint64
	MaxDraws int64 // 0 means 4M: four 1024×[25,10] mini-batches in flight
}

// Binding is what the service samples from, attached with Bind once the
// node it serves is up. *server.Serving satisfies Local, FeatureSource and
// DeltaSource at once.
type Binding struct {
	Local  Local
	Router Router
	// Peer is the fan-out to other nodes. nil means none: a hop over a
	// partition this node does not hold fails UNAVAILABLE.
	Peer PeerFunc
	// Features and Deltas may be nil: GetFeatures and SubscribeDeltas are
	// then UNIMPLEMENTED and sample blocks carry no refs.
	Features FeatureSource
	Deltas   DeltaSource
}

// FeatureSource hands out feature rows: as arena references for the
// partitions this node holds, and as bytes for GetFeatures.
type FeatureSource interface {
	// Refs gathers vids' rows of group in partition pid into one span of
	// the group's arena and describes it; release frees the span. Vids
	// without a row are left out of the ref's vid list.
	Refs(ctx context.Context, pid uint32, group string, vids []uint64) (*rpc.FeatureRef, func(), error)
	// Bytes streams the rows of vids in group, in blocks. An error
	// wrapping ErrFeaturesRemote means a vid lives on another node.
	Bytes(ctx context.Context, group string, vids []uint64, emit func(*rpc.FeatureBlock) error) error
}

// ErrFeaturesRemote is wrapped by a FeatureSource asked for a partition
// this node does not hold. Feature refs are arena offsets on one host, so
// a remote partition's rows are the sidecar's business, not a hop.
var ErrFeaturesRemote = errors.New("sampling: features for a partition this node does not hold")

// DeltaSource is the change feed: one ring per hosted partition, and the
// snapshot a resyncing subscriber should re-read from.
type DeltaSource interface {
	Partitions() []uint32
	Ring(pid uint32) *deltas.Ring
	// Wait blocks until some ring has an entry newer than its cursor.
	Wait(ctx context.Context, cursors map[uint32]uint64) error
	SnapshotTS(pid uint32) uint64
}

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

	mu sync.RWMutex
	b  Binding
}

func NewService(opts Options) *Service {
	if opts.MaxDraws <= 0 {
		opts.MaxDraws = 4 << 20
	}
	return &Service{opts: opts, quota: NewQuota(opts.MaxDraws)}
}

// Bind attaches what the service samples from. May be called again to
// rebind; RPCs in flight keep the binding they started with.
func (s *Service) Bind(b Binding) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b = b
}

// Register puts the service on g.
func (s *Service) Register(g *grpc.Server) { rpc.RegisterSamplingServer(g, s) }

func (s *Service) String() string { return fmt.Sprintf("sampling.Service(node %d)", s.opts.Self) }

// bound returns the binding, or UNAVAILABLE before Bind.
func (s *Service) bound() (Binding, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.b.Local == nil || s.b.Router == nil {
		return Binding{}, status.Error(codes.Unavailable, "sampling: service not bound to a node yet")
	}
	return s.b, nil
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
	b, err := s.bound()
	if err != nil {
		return err
	}
	if len(req.GetFeatureGroups()) > 0 && b.Features == nil {
		return status.Error(codes.Unimplemented, "sampling: this node serves no feature groups")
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
		edges, snaps, err := s.sampleAcross(ctx, b, frontier, seedOf, etypes, p, req.GetTs())
		if err != nil {
			return err
		}
		lastHop := hop == len(req.GetFanout())-1
		// The dsts are the next frontier, and on the last hop they are only
		// needed to name the leaves' features: dedup-sorting a quarter of
		// a million edges is a third of a mini-batch, so it is skipped when
		// nothing asks.
		var next, nextSeeds []uint64
		if !lastHop || len(req.GetFeatureGroups()) > 0 {
			next, nextSeeds = nextFrontier(edges)
		}
		block := &rpc.SampleBlock{
			Hop: uint32(hop), Edges: EncodeEdges(edges, false), Frontier: EncodeVIDs(frontier),
			Snapshots: snaps,
		}
		releaseEdges(edges)
		// Refs cover this hop's inputs; the last block also covers its
		// outputs, which no later hop will list as a frontier. Together
		// that is every vertex the trainer holds an edge for.
		want := frontier
		if lastHop || len(next) == 0 {
			want = union(frontier, next)
		}
		refs, releaseRefs, err := s.featureRefs(ctx, b, want, req.GetFeatureGroups())
		if err != nil {
			return err
		}
		block.Features = refs
		err = stream.Send(block)
		releaseRefs()
		if err != nil {
			return err
		}
		if lastHop || len(next) == 0 {
			break
		}
		frontier, seedOf = next, nextSeeds
	}
	return nil
}

// featureRefs gathers one ref per (group, local partition) over vids.
// Partitions not held here get no ref: an arena offset means nothing
// off-host, and the trainer's sidecar pulls those through GetFeatures.
func (s *Service) featureRefs(ctx context.Context, b Binding, vids []uint64, groups []string) ([]*rpc.FeatureRef, func(), error) {
	if len(groups) == 0 || len(vids) == 0 {
		return nil, func() {}, nil
	}
	buckets, _ := bucketFrontier(ctx, b.Router, vids, vids)
	pids := make([]uint32, 0, len(buckets))
	for pid := range buckets {
		if b.Local.Hosts(pid) {
			pids = append(pids, pid)
		}
	}
	slices.Sort(pids)
	var refs []*rpc.FeatureRef
	var releases []func()
	releaseAll := func() {
		for _, r := range releases {
			r()
		}
	}
	for _, pid := range pids {
		for _, group := range groups {
			ref, release, err := b.Features.Refs(ctx, pid, group, buckets[pid].frontier)
			if err != nil {
				releaseAll()
				return nil, nil, status.Error(codes.Unavailable, err.Error())
			}
			refs = append(refs, ref)
			releases = append(releases, release)
		}
	}
	return refs, releaseAll, nil
}

// union merges two ascending, distinct vid lists.
func union(a, b []uint64) []uint64 {
	out := make([]uint64, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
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
func (s *Service) sampleAcross(ctx context.Context, b Binding, frontier, seedOf []uint64,
	etypes []uint16, p HopParams, wantTS uint64) ([]Edge, []*rpc.PartitionSnapshot, error) {

	buckets, _ := bucketFrontier(ctx, b.Router, frontier, seedOf)
	var (
		mu      sync.Mutex
		results = map[uint32]hopResult{}
		wg      sync.WaitGroup
		first   error
	)
	one := func(pid uint32, bk *bucket) {
		var got []Edge
		var ts uint64
		var err error
		if b.Local.Hosts(pid) {
			got, ts, err = s.hopLocal(ctx, b.Local, pid, bk.frontier, bk.seedOf, etypes, p)
		} else {
			got, ts, err = s.hopRemote(ctx, b, pid, bk.frontier, bk.seedOf, etypes, p)
		}
		if err == nil && wantTS > ts {
			err = status.Errorf(codes.FailedPrecondition,
				"sampling: partition %d's snapshot is at %d, older than the %d asked; call RefreshSnapshot",
				pid, ts, wantTS)
		}
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			if first == nil {
				first = err
			}
			return
		}
		results[pid] = hopResult{edges: got, ts: ts}
	}
	// One partition -- the whole single-node case -- runs on this
	// goroutine; a hand-off per hop is measurable at the latencies here.
	if len(buckets) == 1 {
		for pid, bk := range buckets {
			one(pid, bk)
		}
	} else {
		for pid, bk := range buckets {
			wg.Add(1)
			go func(pid uint32, bk *bucket) {
				defer wg.Done()
				one(pid, bk)
			}(pid, bk)
		}
		wg.Wait()
	}
	if first != nil {
		return nil, nil, first
	}
	pids := make([]uint32, 0, len(results))
	for pid := range results {
		pids = append(pids, pid)
	}
	slices.Sort(pids)
	snaps := make([]*rpc.PartitionSnapshot, 0, len(pids))
	total := 0
	for _, pid := range pids {
		r := results[pid]
		total += len(r.edges)
		snaps = append(snaps, &rpc.PartitionSnapshot{PartitionId: pid, SnapshotTs: r.ts})
	}
	if len(pids) == 1 {
		return results[pids[0]].edges, snaps, nil
	}
	edges := edgeBuf(total)
	for _, pid := range pids {
		edges = append(edges, results[pid].edges...)
		releaseEdges(results[pid].edges)
	}
	return edges, snaps, nil
}

// hopLocal samples one partition held here.
func (s *Service) hopLocal(ctx context.Context, local Local, pid uint32, frontier, seedOf []uint64,
	etypes []uint16, p HopParams) ([]Edge, uint64, error) {
	smp, ts, err := local.Open(ctx, pid, etypes)
	if err != nil {
		return nil, 0, status.Error(codes.Unavailable, err.Error())
	}
	defer smp.Close()
	return sampleHop(smp, pid, frontier, seedOf, p), ts, nil
}

// hopRemote asks the node serving pid for one hop. One retry after a
// directory refresh: a split between routing and asking moves the
// partition, and the first node says NOT_FOUND.
func (s *Service) hopRemote(ctx context.Context, b Binding, pid uint32, frontier, seedOf []uint64,
	etypes []uint16, p HopParams) ([]Edge, uint64, error) {
	peer, router := b.Peer, b.Router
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
//
// Sort the bare dst column (the specialised sort, no comparator), dedup,
// then attribute seeds with a binary search per edge. A struct sort with
// a comparator was 40% of a hop's CPU; this is a few percent.
func nextFrontier(edges []Edge) (frontier, seedOf []uint64) {
	if len(edges) == 0 {
		return nil, nil
	}
	frontier = make([]uint64, len(edges))
	for i, e := range edges {
		frontier[i] = e.Dst
	}
	slices.Sort(frontier)
	frontier = slices.Compact(frontier)
	seedOf = make([]uint64, len(frontier))
	seen := make([]bool, len(frontier))
	for _, e := range edges {
		i, _ := slices.BinarySearch(frontier, e.Dst)
		if !seen[i] {
			seen[i] = true
			seedOf[i] = e.Seed
		}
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
	b, err := s.bound()
	if err != nil {
		return nil, err
	}
	local := b.Local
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
	b, err := s.bound()
	if err != nil {
		return nil, err
	}
	local := b.Local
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

// GetFeatures streams the rows of the requested vids in one group.
func (s *Service) GetFeatures(req *rpc.FeatureRequest, stream rpc.Sampling_GetFeaturesServer) error {
	b, err := s.bound()
	if err != nil {
		return err
	}
	if b.Features == nil {
		return status.Error(codes.Unimplemented, "sampling: this node serves no feature groups")
	}
	vids, err := DecodeVIDs(req.GetVids())
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetGroup() == "" || len(vids) == 0 {
		return status.Error(codes.InvalidArgument, "sampling: group and vids are required")
	}
	err = b.Features.Bytes(stream.Context(), req.GetGroup(), vids, stream.Send)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrFeaturesRemote):
		return status.Error(codes.Unimplemented, err.Error())
	case status.Code(err) != codes.Unknown:
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// deltaBatch bounds one GraphDelta's entries: 64k edges is ~2 MiB packed.
const deltaBatch = 65536

// SubscribeDeltas streams adjacency changes since a timestamp, per
// partition, and stays open until the client goes away. A subscriber
// whose since_ts predates a ring gets one delta with resync set and the
// snapshot timestamp to re-read from, then continues from there.
func (s *Service) SubscribeDeltas(req *rpc.DeltaSubscription, stream rpc.Sampling_SubscribeDeltasServer) error {
	b, err := s.bound()
	if err != nil {
		return err
	}
	if b.Deltas == nil {
		return status.Error(codes.Unimplemented, "sampling: no delta source on this node")
	}
	ctx := stream.Context()
	pids := req.GetPartitionIds()
	if len(pids) == 0 {
		pids = b.Local.Hosted()
	}
	for _, pid := range pids {
		if !b.Local.Hosts(pid) {
			return status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d", pid, s.opts.Self)
		}
	}
	cursors := make(map[uint32]uint64, len(pids))
	for _, pid := range pids {
		cursors[pid] = req.GetSinceTs()
	}
	// A resync is reported once per partition, on the first delta.
	resynced := map[uint32]bool{}
	send := func(pid uint32, es []deltas.Entry, resync bool) error {
		var ins, del []Edge
		var ts uint64
		for _, e := range es {
			edge := Edge{Seed: e.Src, Src: e.Src, Dst: e.Dst, EType: e.EType}
			if e.Del {
				del = append(del, edge)
			} else {
				ins = append(ins, edge)
			}
			ts = e.TS
		}
		return stream.Send(&rpc.GraphDelta{
			Ts: ts, PartitionId: pid, Inserted: EncodeEdges(ins, false), Deleted: EncodeEdges(del, false),
			Resync: resync, SnapshotTs: b.Deltas.SnapshotTS(pid),
		})
	}
	for {
		progressed := false
		for _, pid := range pids {
			es, resync, next := b.Deltas.Ring(pid).Since(cursors[pid], deltaBatch)
			resync = resync && !resynced[pid]
			if len(es) == 0 && !resync {
				continue
			}
			progressed = true
			if err := send(pid, es, resync); err != nil {
				return err
			}
			resynced[pid] = resynced[pid] || resync
			cursors[pid] = next
		}
		if progressed {
			continue
		}
		if err := b.Deltas.Wait(ctx, cursors); err != nil {
			return status.FromContextError(err).Err()
		}
	}
}

package sampling

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/deltas"
	"triegraph/internal/obs"
	"triegraph/internal/rpc"
)

// PeerFunc returns the sampling stub for another node, for hops over
// partitions this node does not hold.
type PeerFunc func(node uint64) (rpc.SamplingClient, error)

// Options configures the service on one node.
type Options struct {
	Self     uint64
	MaxDraws int64 // 0 means DefaultMaxDraws: four 1024×[25,10] mini-batches in flight
}

// DefaultMaxDraws is the quota's default when Options.MaxDraws is 0: four
// 1024×[25,10] mini-batches in flight.
const DefaultMaxDraws int64 = 4 << 20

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
	// Bytes streams the rows of vids in group, in blocks, each naming its
	// partition and snapshot. It serves only what this node holds: a vid
	// in a partition it does not host, or outside the partition's current
	// range, is an error wrapping ErrFeaturesMoved when peer is set (the
	// caller read another node's directory and must re-resolve) and
	// ErrFeaturesRemote otherwise. Crossing nodes is Service.GetFeatures's
	// job, not the source's.
	Bytes(ctx context.Context, group string, vids []uint64, peer bool, emit func(*rpc.FeatureBlock) error) error
}

// Errors a FeatureSource wraps so the service can answer with the right
// status: a vid this node does not hold is a stale route -- OUT_OF_RANGE
// for a peer, which re-resolves, and for anyone else a failed relay,
// UNAVAILABLE (never UNIMPLEMENTED: the node relays rows it lacks); a
// group no partition has is NOT_FOUND; a gather region full of spans other
// streams still hold is RESOURCE_EXHAUSTED, to retry.
var (
	ErrFeaturesRemote = errors.New("sampling: features for a partition this node does not hold")
	ErrFeaturesMoved  = errors.New("sampling: the vertex is no longer in a partition this node holds")
	ErrNoFeatureGroup = errors.New("sampling: no such feature group")
	ErrFeaturesBusy   = errors.New("sampling: feature gather region is full")
)

// featureStatus maps a FeatureSource error to its status.
func featureStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrFeaturesMoved):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, ErrFeaturesRemote):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrNoFeatureGroup):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrFeaturesBusy):
		return status.Error(codes.ResourceExhausted, err.Error())
	case status.Code(err) != codes.Unknown:
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// DeltaSource is the change feed: one ring per hosted partition, and the
// snapshot a resyncing subscriber should re-read from.
type DeltaSource interface {
	Partitions() []uint32
	// Timestamped reports whether entries carry commit timestamps that
	// order across partitions. Without them a cursor is meaningless
	// across a split, and SubscribeDeltas refuses.
	Timestamped() bool
	Ring(pid uint32) *deltas.Ring
	// Wait blocks until some ring has an entry newer than its cursor.
	Wait(ctx context.Context, cursors map[uint32]uint64) error
	SnapshotTS(pid uint32) uint64
	// PropID resolves a feature group's name to its property id in pid's
	// catalog. ok is false while no such property exists: a group named
	// before anything has written it streams nothing yet. The lookup
	// consults the store behind a stale catalog handle and, in a cluster,
	// PD's registry. err is the catalog failing to open or the registry
	// failing to answer -- never a missing name.
	PropID(pid uint32, name string) (id uint16, ok bool, err error)
	// PropName is "" when nothing names the property; err as for PropID.
	PropName(pid uint32, id uint16) (string, error)
	// RefreshCatalog re-reads pid's names from the store, unconditionally.
	RefreshCatalog(pid uint32) error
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
	merge mergeTimings // the merged delta stream's directory timings

	mu sync.RWMutex
	b  Binding
}

func NewService(opts Options) *Service {
	if opts.MaxDraws <= 0 {
		opts.MaxDraws = DefaultMaxDraws
	}
	return &Service{opts: opts, quota: NewQuota(opts.MaxDraws), merge: defaultMergeTimings}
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

	// Feature spans are held until the stream ends (spec §5): a trainer
	// reads a block's span from the shared file after receiving the block,
	// and a span released at Send could be reused by the next hop's gather
	// before the read.
	var releases []func()
	defer func() {
		for _, r := range releases {
			r()
		}
	}()
	etypes := toEtypes(req.GetEtypes())
	frontier, seedOf := dedupSeeds(req.GetSeeds())
	for hop, k := range req.GetFanout() {
		p := HopParams{K: int(k), Policy: req.GetPolicy(), WithReplacement: req.GetWithReplacement(),
			Hop: uint8(hop), RNGSeed: req.GetSeed()}
		edges, snaps, unrouted, err := s.sampleAcross(ctx, b, frontier, seedOf, etypes, p, req.GetTs())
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
			Snapshots: snaps, Unrouted: uint32(unrouted),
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
		releases = append(releases, releaseRefs)
		block.Features = refs
		if err := stream.Send(block); err != nil {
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
	buckets, _, err := bucketFrontier(ctx, b.Router, vids, vids)
	if err != nil {
		return nil, nil, status.Error(codes.Unavailable, err.Error())
	}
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
				return nil, nil, featureStatus(err)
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
//
// A partition that answers OUT_OF_RANGE no longer holds some of what it
// was asked -- it split after the directory was read. Its vertices are
// routed again through a fresh directory and asked once more; a second
// refusal means the directory is still behind, and the hop fails rather
// than tiling the frontier short.
func (s *Service) sampleAcross(ctx context.Context, b Binding, frontier, seedOf []uint64,
	etypes []uint16, p HopParams, wantTS uint64) ([]Edge, []*rpc.PartitionSnapshot, int, error) {

	buckets, unrouted, err := bucketFrontier(ctx, b.Router, frontier, seedOf)
	if err != nil {
		return nil, nil, 0, status.Error(codes.Unavailable, err.Error())
	}
	results := map[uint32]hopResult{}
	moved, err := s.hopBuckets(ctx, b, buckets, etypes, p, wantTS, results)
	if err != nil {
		return nil, nil, 0, err
	}
	if len(moved) > 0 {
		b.Router.Invalidate()
		var again, seeds []uint64
		for _, bk := range moved {
			again = append(again, bk.frontier...)
			seeds = append(seeds, bk.seedOf...)
		}
		rebucketed, more, err := bucketFrontier(ctx, b.Router, again, seeds)
		if err != nil {
			return nil, nil, 0, status.Error(codes.Unavailable, err.Error())
		}
		unrouted += more
		for pid := range rebucketed {
			if _, done := results[pid]; done {
				// Already answered this hop and now asked for more of its
				// vertices: the merge below would interleave two draws.
				// A split has moved vertices INTO a partition that was
				// also asked; ask it whole, once more.
				delete(results, pid)
				rebucketed[pid].frontier = append(rebucketed[pid].frontier, buckets[pid].frontier...)
				rebucketed[pid].seedOf = append(rebucketed[pid].seedOf, buckets[pid].seedOf...)
			}
		}
		stillMoved, err := s.hopBuckets(ctx, b, rebucketed, etypes, p, wantTS, results)
		if err != nil {
			return nil, nil, 0, err
		}
		if len(stillMoved) > 0 {
			pids := make([]uint32, 0, len(stillMoved))
			for pid := range stillMoved {
				pids = append(pids, pid)
			}
			return nil, nil, 0, status.Errorf(codes.Unavailable,
				"sampling: partitions %v refused vertices the directory routes to them; the directory is behind a split",
				pids)
		}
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
		return results[pids[0]].edges, snaps, unrouted, nil
	}
	edges := edgeBuf(total)
	for _, pid := range pids {
		edges = append(edges, results[pid].edges...)
		releaseEdges(results[pid].edges)
	}
	return edges, snaps, unrouted, nil
}

// hopBuckets runs one hop over each bucket, concurrently when there are
// several, filling results. Buckets a partition refused as OUT_OF_RANGE
// are returned for re-routing rather than failed.
func (s *Service) hopBuckets(ctx context.Context, b Binding, buckets map[uint32]*bucket, etypes []uint16,
	p HopParams, wantTS uint64, results map[uint32]hopResult) (map[uint32]*bucket, error) {
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		first error
		moved = map[uint32]*bucket{}
	)
	one := func(pid uint32, bk *bucket) {
		var got []Edge
		var ts uint64
		var err error
		if b.Local.Hosts(pid) {
			got, ts, err = s.hopLocal(ctx, b.Local, pid, bk.frontier, bk.seedOf, etypes, p, wantTS)
		} else {
			got, ts, err = s.hopRemote(ctx, b, pid, bk.frontier, bk.seedOf, etypes, p)
		}
		if err == nil && wantTS > ts {
			err = staleSnapshot(pid, ts, wantTS)
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err == nil:
			results[pid] = hopResult{edges: got, ts: ts}
		case status.Code(err) == codes.OutOfRange:
			moved[pid] = bk
		case first == nil:
			first = err
		}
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
		return nil, first
	}
	return moved, nil
}

// checkOwned refuses a frontier that pid's current range does not hold
// whole: the partition split after the caller's directory was read. The
// range is read once per hop, not per vertex: it is a store read.
func checkOwned(local Local, pid uint32, frontier []uint64) error {
	r, ok := local.Range(pid)
	if !ok {
		return nil
	}
	for _, v := range frontier {
		if !r.Contains(v) {
			return status.Errorf(codes.OutOfRange,
				"sampling: vertex %d is no longer in partition %d's range [%d,%d); the directory is stale",
				v, pid, r.Lo, r.Hi)
		}
	}
	return nil
}

// staleSnapshot is the FAILED_PRECONDITION for a Ring older than asked.
func staleSnapshot(pid uint32, ts, wantTS uint64) error {
	return status.Errorf(codes.FailedPrecondition,
		"sampling: partition %d's snapshot is at %d, older than the %d asked; call RefreshSnapshot",
		pid, ts, wantTS)
}

// hopLocal samples one partition held here. wantTS is checked before the
// draws, not after: a hop over a stale Ring is work thrown away.
func (s *Service) hopLocal(ctx context.Context, local Local, pid uint32, frontier, seedOf []uint64,
	etypes []uint16, p HopParams, wantTS uint64) ([]Edge, uint64, error) {
	if err := checkOwned(local, pid, frontier); err != nil {
		return nil, 0, err
	}
	smp, ts, err := local.Open(ctx, pid, etypes)
	if err != nil {
		return nil, 0, status.Error(codes.Unavailable, err.Error())
	}
	defer smp.Close()
	if wantTS > ts {
		return nil, ts, staleSnapshot(pid, ts, wantTS)
	}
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
	// A peer's snapshot rule is the coordinator's to apply: the hop
	// returns its timestamp and the coordinator compares.
	edges, ts, err := s.hopLocal(ctx, local, pid, frontier, seedOf, toEtypes(req.GetEtypes()), p, 0)
	if err != nil {
		return nil, err
	}
	return &rpc.HopResponse{Edges: EncodeEdges(edges, false), SnapshotTs: ts}, nil
}

// Refresher is what RefreshSnapshot needs from Local; *server.Serving has it.
type Refresher interface {
	// Refresh rebuilds pid's snapshot and returns its timestamp. Inside
	// the rate limit it returns the current timestamp and an error
	// wrapping ErrRefreshTooSoon.
	Refresh(ctx context.Context, pid uint32) (uint64, error)
}

// ErrRefreshTooSoon is wrapped by a Refresher inside its rate limit.
var ErrRefreshTooSoon = errors.New("sampling: snapshot was rebuilt too recently")

func (s *Service) RefreshSnapshot(ctx context.Context, req *rpc.RefreshRequest) (*rpc.RefreshResponse, error) {
	b, err := s.bound()
	if err != nil {
		return nil, err
	}
	local := b.Local
	if !local.Hosts(req.GetPartitionId()) {
		if req.GetPeer() {
			return nil, status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d",
				req.GetPartitionId(), s.opts.Self)
		}
		return s.refreshRemote(ctx, b, req.GetPartitionId())
	}
	r, ok := local.(Refresher)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "sampling: this node cannot rebuild snapshots")
	}
	ts, err := r.Refresh(ctx, req.GetPartitionId())
	if errors.Is(err, ErrRefreshTooSoon) {
		// Inside the rate limit: OK with the snapshot the node has, and
		// why it was not rebuilt. An error status would carry no
		// timestamp (gRPC drops the response on a non-OK status), and
		// the caller's next move depends on it.
		return &rpc.RefreshResponse{SnapshotTs: ts, Rebuilt: false, Reason: err.Error()}, nil
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &rpc.RefreshResponse{SnapshotTs: ts, Rebuilt: true}, nil
}

// refreshRemote relays RefreshSnapshot to the node serving pid. A trainer
// talks to one node, and a resync may name a partition that node does not
// hold -- whose re-read must still be at a snapshot newer than the loss --
// so the attached node asks the owner, the same node a sample or feature
// pull of pid is routed to. The peer is asked as a peer: one that no longer
// holds pid says NOT_FOUND rather than relaying again, the directory is
// re-read, and the owner it names now is asked once more.
func (s *Service) refreshRemote(ctx context.Context, b Binding, pid uint32) (*rpc.RefreshResponse, error) {
	if b.Peer == nil {
		return nil, status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d", pid, s.opts.Self)
	}
	var last error
	for attempt := 0; attempt < 2; attempt++ {
		node, err := b.Router.Serve(ctx, pid)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		if node == s.opts.Self {
			return nil, status.Errorf(codes.Unavailable,
				"sampling: partition %d is routed to this node but not open here yet", pid)
		}
		cl, err := b.Peer(node)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		resp, err := cl.RefreshSnapshot(ctx, &rpc.RefreshRequest{PartitionId: pid, Peer: true})
		if err == nil {
			return resp, nil
		}
		last = remoteStatus(err)
		if status.Code(err) != codes.NotFound {
			return nil, last
		}
		b.Router.Invalidate()
	}
	return nil, last
}

// GetFeatures streams the rows of the requested vids in one group.
//
// A peer call (a node reading for another) is answered from this node's
// partitions only: a vid it does not hold is OUT_OF_RANGE so the caller
// re-resolves. Any other call is the relay: each vid is routed to its
// partition, local partitions are read here and remote ones are pulled
// from their owner as a peer, so the caller sees one complete stream
// whichever node it asked. Blocks come in ascending partition order per
// attempt, not across a re-route (every block names its partition).
// It charges no quota: a feature row costs a read, not a sampling draw,
// and a relayed read is no more expensive than a local one.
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
	ctx, group := stream.Context(), req.GetGroup()
	if req.GetPeer() {
		return featureStatus(b.Features.Bytes(ctx, group, vids, true, stream.Send))
	}
	return s.relayFeatures(ctx, b, group, vids, stream.Send)
}

// relayFeatures reads vids' rows from wherever they live. A refusal that
// says the route was stale (the owner no longer holds a vid) invalidates
// the directory and re-routes what is left once; a second refusal is
// UNAVAILABLE, because a directory that was just refreshed and still
// disagrees with the nodes is a cluster mid-change, not a client error.
func (s *Service) relayFeatures(ctx context.Context, b Binding, group string, vids []uint64,
	emit func(*rpc.FeatureBlock) error) error {
	pending := vids
	var found bool
attempts:
	for attempt := 0; ; attempt++ {
		byPID, err := routeVIDs(ctx, b.Router, pending)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		pids := make([]uint32, 0, len(byPID))
		for pid := range byPID {
			pids = append(pids, pid)
		}
		slices.Sort(pids)
		for i, pid := range pids {
			var err error
			if b.Local.Hosts(pid) {
				err = b.Features.Bytes(ctx, group, byPID[pid], false, emit)
			} else {
				err = s.featuresRemote(ctx, b, pid, group, byPID[pid], emit)
			}
			switch {
			case err == nil:
				found = true
			case errors.Is(err, ErrNoFeatureGroup) || status.Code(err) == codes.NotFound:
				// This partition has no such group; another may.
			case errors.Is(err, ErrFeaturesRemote) || errors.Is(err, ErrFeaturesMoved) ||
				status.Code(err) == codes.OutOfRange:
				if attempt == 1 {
					return status.Errorf(codes.Unavailable,
						"sampling: partition %d still refuses its vertices after a directory refresh: %v", pid, err)
				}
				// Everything from this partition on is unserved: the
				// earlier partitions' rows are already out.
				pending = pending[:0:0]
				for _, p := range pids[i:] {
					pending = append(pending, byPID[p]...)
				}
				b.Router.Invalidate()
				continue attempts
			default:
				return featureStatus(err)
			}
		}
		if !found {
			return status.Errorf(codes.NotFound, "%v: no partition has %q", ErrNoFeatureGroup, group)
		}
		return nil
	}
}

// routeVIDs buckets vids by the partition the directory says holds them.
// A vid in no partition's range fails the call, as does an unreachable
// directory: leaving it out would be a silently missing row.
func routeVIDs(ctx context.Context, r Router, vids []uint64) (map[uint32][]uint64, error) {
	out := map[uint32][]uint64{}
	for _, v := range vids {
		pid, err := r.Route(ctx, v)
		if err != nil {
			return nil, err
		}
		out[pid] = append(out[pid], v)
	}
	return out, nil
}

// featuresRemote pulls vids' rows of pid from the node serving it, as a
// peer, and passes each block to emit. A failure to reach the node is
// UNAVAILABLE; the owner's own refusal (OUT_OF_RANGE: it no longer holds
// a vid) comes back as is for the caller to re-route.
func (s *Service) featuresRemote(ctx context.Context, b Binding, pid uint32, group string, vids []uint64,
	emit func(*rpc.FeatureBlock) error) error {
	if b.Peer == nil {
		return status.Errorf(codes.Unavailable,
			"sampling: partition %d is not hosted on node %d and no fan-out is configured", pid, s.opts.Self)
	}
	node, err := b.Router.Serve(ctx, pid)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	if node == s.opts.Self {
		return status.Errorf(codes.Unavailable,
			"sampling: partition %d is routed to this node but not open here yet", pid)
	}
	cl, err := b.Peer(node)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	rs, err := cl.GetFeatures(ctx, &rpc.FeatureRequest{Group: group, Vids: EncodeVIDs(vids), Peer: true})
	if err != nil {
		return remoteStatus(err)
	}
	for {
		blk, err := rs.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return remoteStatus(err)
		}
		if err := emit(blk); err != nil {
			return err
		}
	}
}

// remoteStatus keeps a peer's refusals the relay acts on and turns any
// other failure -- a dead connection included -- into UNAVAILABLE rather
// than leaking a transport error as UNKNOWN.
func remoteStatus(err error) error {
	switch status.Code(err) {
	case codes.OutOfRange, codes.NotFound, codes.ResourceExhausted, codes.InvalidArgument, codes.Canceled,
		codes.DeadlineExceeded, codes.Unavailable:
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// deltaBatchBytes bounds what one Ring.Since call returns, in ring bytes,
// and so what one GraphDelta carries: the transport's 4 MiB message bound
// (featureBlockBytes). Wire size is below ring size -- an edge is 16 bytes
// on the wire against EntryBytes in the ring, a row is the same bytes plus
// an 8-byte vid -- so a batch fits. Only one timestamp's entries larger
// than the bound could exceed it, and Since never splits a timestamp.
const deltaBatchBytes = 4 << 20

// deltaSendTimeout is how long one delta may sit in a blocked Send before
// the subscriber is dropped (spec §6): a trainer that cannot keep up
// would otherwise hold ring entries' worth of memory in the transport
// while the ring laps it anyway.
const deltaSendTimeout = 5 * time.Second

// sendWithin runs send and gives up after d, returning RESOURCE_EXHAUSTED.
// A gRPC Send blocks on flow control with no timeout of its own; the
// stream's context ends when the handler returns, which unblocks it.
//
// A drop is counted in obs.DeltaSubscribersDropped under stream.
func sendWithin(ctx context.Context, d time.Duration, stream string, send func() error) error {
	done := make(chan error, 1)
	go func() { done <- send() }()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-t.C:
		obs.DeltaSubscribersDropped.WithLabelValues(stream).Inc()
		return status.Errorf(codes.ResourceExhausted, "sampling: subscriber did not take a delta within %s; dropped", d)
	}
}

// deltaAcc collects the data entries between two topology events into one
// GraphDelta.
type deltaAcc struct {
	// edges is the newest op on each edge, order its first appearance:
	// like a feature row, a delete then a re-insert in one message is an
	// insert only (and an insert then a delete a delete), or a consumer
	// applying inserts before deletes would end up without the edge.
	edges map[Edge]bool // value: deleted
	order []Edge
	size  int // estimated wire bytes
	// feats is, per property, the newest entry for each vid: a later write
	// or delete of a vid supersedes an earlier one in the same message.
	feats map[uint16]map[uint64]deltas.Entry
	ts    uint64
	any   bool
}

// deltaRefreshEvery is how often one subscription reloads a partition's
// catalog for the same unnameable property.
const deltaRefreshEvery = time.Second

type propRef struct {
	pid  uint32
	prop uint16
}

// deltaFraming is headroom under the wire bound for protobuf framing, which
// the size estimate does not count.
const deltaFraming = 4096

func entryWireBytes(e deltas.Entry) int {
	if e.Kind == deltas.KindEdge {
		return edgeWireBytes
	}
	return 8 + len(e.Row)
}

// edgeWireBytes over-estimates an edge on the wire (EncodeEdges), for
// chunking only.
const edgeWireBytes = 24

func (a *deltaAcc) add(e deltas.Entry, groups map[uint16]string) {
	switch e.Kind {
	case deltas.KindEdge:
		edge := Edge{Seed: e.Src, Src: e.Src, Dst: e.Dst, EType: e.EType}
		if a.edges == nil {
			a.edges = map[Edge]bool{}
		}
		if _, seen := a.edges[edge]; !seen {
			a.order = append(a.order, edge)
			a.size += edgeWireBytes
		}
		a.edges[edge] = e.Del
	case deltas.KindFeature:
		// The ring records every property delete and every non-vector
		// write, whatever the property, so the subscription's groups
		// filter here.
		if _, ok := groups[e.Prop]; !ok {
			return
		}
		if a.feats == nil {
			a.feats = map[uint16]map[uint64]deltas.Entry{}
		}
		if a.feats[e.Prop] == nil {
			a.feats[e.Prop] = map[uint64]deltas.Entry{}
		}
		a.feats[e.Prop][e.VID] = e
		a.size += 8 + len(e.Row)
	default:
		return
	}
	a.ts, a.any = e.TS, true
}

// featureDeltas packs each group's rows in vid order. A group whose rows
// differ in dtype or dims (the property was rewritten with another shape)
// gets one FeatureDelta per shape, since a FeatureDelta has one.
func (a *deltaAcc) featureDeltas(groups map[uint16]string) []*rpc.FeatureDelta {
	props := make([]uint16, 0, len(a.feats))
	for p := range a.feats {
		props = append(props, p)
	}
	slices.SortFunc(props, func(x, y uint16) int { return strings.Compare(groups[x], groups[y]) })
	var out []*rpc.FeatureDelta
	for _, p := range props {
		rows := a.feats[p]
		vids := make([]uint64, 0, len(rows))
		for v := range rows {
			vids = append(vids, v)
		}
		slices.Sort(vids)
		type shape struct {
			dt   uint8
			dims uint32
		}
		first := len(out)
		byShape := map[shape]*rpc.FeatureDelta{}
		var deleted []uint64
		for _, v := range vids {
			e := rows[v]
			if e.Del {
				deleted = append(deleted, v)
				continue
			}
			k := shape{e.DType, e.Dims}
			fd := byShape[k]
			if fd == nil {
				fd = &rpc.FeatureDelta{Group: groups[p], Dtype: rpc.DType(e.DType), Dims: e.Dims}
				byShape[k] = fd
				out = append(out, fd)
			}
			fd.Vids = binary.LittleEndian.AppendUint64(fd.Vids, v)
			fd.Rows = append(fd.Rows, e.Row...)
		}
		if len(deleted) > 0 {
			if len(out) == first {
				out = append(out, &rpc.FeatureDelta{Group: groups[p]})
			}
			out[first].Deleted = EncodeVIDs(deleted)
		}
	}
	return out
}

func topologyKind(k deltas.TopologyKind) rpc.TopologyEvent_Kind {
	switch k {
	case deltas.TopologySplit:
		return rpc.TopologyEvent_SPLIT
	case deltas.TopologyBorn:
		return rpc.TopologyEvent_BORN
	case deltas.TopologyMergedFrom:
		return rpc.TopologyEvent_MERGED_FROM
	case deltas.TopologyMergedInto:
		return rpc.TopologyEvent_MERGED_INTO
	}
	return rpc.TopologyEvent_KIND_UNSPECIFIED
}

// deltaMessages turns one Since result into GraphDeltas: the data entries
// between topology events in one, each topology event in its own, in
// timestamp order, so a consumer sees a split exactly between the changes
// before it and after it. prev is the closed timestamp already delivered
// and closed where Since says everything through is delivered.
//
// Ring.Since never splits a timestamp, but the wire has a bound
// (deltaBatchBytes), so a message that outgrows it is cut, even inside one
// timestamp. A cut between timestamps promises the last one in the chunk; a
// cut inside one keeps the previous promise, which is below it. Only the
// last message carries closed. A topology event's timestamp is unique on
// its partition (a split or merge is a Raft command of its own, nothing
// else applies at it), so an event is never part of such a cut.
//
// With nothing to carry the result is one bare message that only advances
// closed_ts.
func deltaMessages(pid uint32, es []deltas.Entry, groups map[uint16]string, prev, closed uint64) []*rpc.GraphDelta {
	var out []*rpc.GraphDelta
	var acc deltaAcc
	lastClosed := prev
	emit := func(m *rpc.GraphDelta) {
		out = append(out, m)
		lastClosed = m.ClosedTs
	}
	flush := func(promise uint64) {
		if !acc.any {
			acc = deltaAcc{}
			return
		}
		var ins, del []Edge
		for _, e := range acc.order {
			if acc.edges[e] {
				del = append(del, e)
			} else {
				ins = append(ins, e)
			}
		}
		emit(&rpc.GraphDelta{
			Ts: acc.ts, PartitionId: pid, ClosedTs: promise,
			Inserted: EncodeEdges(ins, false), Deleted: EncodeEdges(del, false),
			Features: acc.featureDeltas(groups),
		})
		acc = deltaAcc{}
	}
	for _, e := range es {
		if e.Kind != deltas.KindTopology {
			if acc.any && acc.size+entryWireBytes(e) > deltaBatchBytes-deltaFraming {
				if e.TS != acc.ts {
					flush(acc.ts)
				} else {
					flush(lastClosed)
				}
			}
			acc.add(e, groups)
			continue
		}
		flush(acc.ts)
		emit(&rpc.GraphDelta{
			Ts: e.TS, PartitionId: pid, ClosedTs: e.TS,
			Topology: &rpc.TopologyEvent{Kind: topologyKind(e.Topo), Other: e.Other, At: e.At},
		})
	}
	flush(acc.ts)
	if len(out) == 0 {
		return []*rpc.GraphDelta{{PartitionId: pid, ClosedTs: closed}}
	}
	out[len(out)-1].ClosedTs = max(out[len(out)-1].ClosedTs, closed)
	return out
}

// SubscribeDeltas streams changes since a timestamp -- edges, the
// subscribed feature groups' rows, split and merge events -- and stays open
// until the client goes away. local = false (a trainer) is the merged
// stream over every subscribed partition in the cluster, wherever it lives,
// with a watermark (mergedDeltas); local = true (a merger asking a peer) is
// this node's own partitions only (nodeDeltas).
//
// Either way every send gets deltaSendTimeout: a subscriber that stops
// reading is dropped rather than left holding the stream's memory.
func (s *Service) SubscribeDeltas(req *rpc.DeltaSubscription, stream rpc.Sampling_SubscribeDeltasServer) error {
	b, err := s.bound()
	if err != nil {
		return err
	}
	if b.Deltas == nil {
		return status.Error(codes.Unimplemented, "sampling: no delta source on this node")
	}
	if !b.Deltas.Timestamped() {
		return status.Error(codes.FailedPrecondition,
			"sampling: deltas need a managed store (managed_store: true), whose changes carry commit timestamps")
	}
	ctx := stream.Context()
	kind := "merged"
	if req.GetLocal() {
		kind = "node"
	}
	send := func(m *rpc.GraphDelta) error {
		return sendWithin(ctx, deltaSendTimeout, kind, func() error { return stream.Send(m) })
	}
	if req.GetLocal() {
		return s.nodeDeltas(ctx, b, req, send)
	}
	return s.mergedDeltas(ctx, b, req, send)
}

// nodeGoneGrace is how long nodeDeltas keeps serving a partition this node
// has stopped hosting before it says NOT_FOUND. A merge marks the donor
// retiring an instant before the donor's ring records the merge event, so
// refusing at once would end the stream just short of the one event that
// tells a merger to stop asking for the donor.
const nodeGoneGrace = time.Second

// nodeHostCheckEvery bounds how long nodeDeltas waits on the rings before
// looking again at which partitions it still hosts: a partition that moved
// away goes quiet rather than waking anyone.
const nodeHostCheckEvery = time.Second

// nodeDeltas is the per-node stream: the partitions this node holds (all of
// them when partition_ids is empty). Every GraphDelta carries closed_ts,
// the partition's time through which everything has been delivered, so an
// idle partition still lets a consumer's clock move. A subscriber whose
// since_ts predates a ring gets one delta with resync set, the vid range to
// re-read and the snapshot timestamp to re-read it from, then continues.
//
// A partition that leaves this node (moved, merged away) is served until
// its ring is drained and nodeGoneGrace has passed, then the stream ends
// NOT_FOUND, so a merger re-routes it instead of waiting on a ring that
// will never move again.
func (s *Service) nodeDeltas(ctx context.Context, b Binding, req *rpc.DeltaSubscription, sendMsg func(*rpc.GraphDelta) error) error {
	pids := req.GetPartitionIds()
	if len(pids) == 0 {
		pids = b.Local.Hosted()
	}
	rings := b.Deltas.Partitions()
	for _, pid := range pids {
		// A ring outlives its partition's departure by a moment: one
		// that is still here may hold the event saying where it went.
		if !b.Local.Hosts(pid) && !slices.Contains(rings, pid) {
			return status.Errorf(codes.NotFound, "sampling: partition %d is not hosted on node %d", pid, s.opts.Self)
		}
	}
	cursors := make(map[uint32]uint64, len(pids))
	for _, pid := range pids {
		cursors[pid] = req.GetSinceTs()
	}
	// warned is the (partition, group) pairs already reported unknown, so
	// a group nobody creates is one log line, not one per pass.
	warned := map[string]bool{}
	// resolve maps pid's requested groups to property ids. A group PropID
	// cannot resolve is looked for again through the batch's own feature
	// rows: a row's property id that has a name is the strongest evidence
	// there is, because names reach a partition's store with (or before)
	// the rows that use them -- down its log in a cluster, from the
	// writer's own Ensure* on one node, carried in a split or merge
	// command. PropID can lag that: PD's registry may have answered
	// "absent" a moment ago for that exact name. So a row whose property
	// names a missing group joins it directly.
	//
	// A row whose property nothing names is refreshed for, rate-limited
	// per (partition, property id): an unresolvable group beside a
	// property that is written but never named would otherwise reload the
	// catalog on every batch, while a new id is still refreshed for at
	// once. A batch filtered while its group is unresolved is consumed
	// (the cursor moves past it), so a change in that window is LOST on
	// this subscription; with names travelling with their rows, the
	// window is a row nothing can name at all.
	//
	// A catalog or registry error fails the stream UNAVAILABLE rather than
	// filtering the batch: the subscriber retries from its cursor.
	refreshedAt := map[propRef]time.Time{}
	resolve := func(pid uint32, es []deltas.Entry) (map[uint16]string, error) {
		groups := map[uint16]string{}
		if len(req.GetFeatureGroups()) == 0 {
			return groups, nil
		}
		unavailable := func(err error) error {
			return status.Errorf(codes.Unavailable, "sampling: partition %d's catalog: %v", pid, err)
		}
		lookup := func() ([]string, error) {
			var missing []string
			for _, g := range req.GetFeatureGroups() {
				id, ok, err := b.Deltas.PropID(pid, g)
				if err != nil {
					return nil, unavailable(err)
				}
				if ok {
					groups[id] = g
				} else {
					missing = append(missing, g)
				}
			}
			return missing, nil
		}
		missing, err := lookup()
		if err != nil || len(missing) == 0 {
			return groups, err
		}
		for _, e := range es {
			if len(missing) == 0 {
				break
			}
			if e.Kind != deltas.KindFeature {
				continue
			}
			if _, ok := groups[e.Prop]; ok {
				continue
			}
			name, err := b.Deltas.PropName(pid, e.Prop)
			if err != nil {
				return nil, unavailable(err)
			}
			if name != "" {
				if i := slices.Index(missing, name); i >= 0 {
					groups[e.Prop] = name
					missing = slices.Delete(missing, i, i+1)
				}
				continue
			}
			k := propRef{pid, e.Prop}
			if t, ok := refreshedAt[k]; ok && time.Since(t) < deltaRefreshEvery {
				continue
			}
			refreshedAt[k] = time.Now()
			if err := b.Deltas.RefreshCatalog(pid); err != nil {
				return nil, unavailable(err)
			}
			if missing, err = lookup(); err != nil {
				return nil, err
			}
			// lookup knows nothing of groups joined through their rows.
			missing = slices.DeleteFunc(missing, func(g string) bool {
				for _, have := range groups {
					if have == g {
						return true
					}
				}
				return false
			})
		}
		for _, g := range missing {
			if k := fmt.Sprintf("%d/%s", pid, g); !warned[k] {
				warned[k] = true
				log.Printf("sampling: feature group %q unknown on partition %d: its changes are not streamed", g, pid)
			}
		}
		return groups, nil
	}
	send := func(pid uint32, es []deltas.Entry, resync bool, prev, closed uint64) error {
		groups, err := resolve(pid, es)
		if err != nil {
			return err
		}
		msgs := deltaMessages(pid, es, groups, prev, closed)
		for _, m := range msgs {
			m.SnapshotTs = b.Deltas.SnapshotTS(pid)
		}
		if resync {
			msgs[0].Resync = true
			if r, ok := b.Local.Range(pid); ok {
				hi := r.Hi
				if hi == ^uint64(0) {
					hi = 0 // the wire's "unbounded"
				}
				msgs[0].Range = &rpc.VidRange{Lo: r.Lo, Hi: hi}
			} else {
				msgs[0].Range = &rpc.VidRange{}
			}
		}
		for _, m := range msgs {
			if err := sendMsg(m); err != nil {
				return err
			}
		}
		return nil
	}
	// undatedSent marks a partition whose undated loss has been reported,
	// so it is not reported again on every pass.
	undatedSent := map[uint32]bool{}
	// lossSent is the loss (the ring's EvictedTS) last reported per
	// partition. A loss can be dated above L -- a snapshot installed, or a
	// ring born, while a transaction's lock holds L back -- and the cursor
	// then stays at L, below the loss, because the lock's commit can still
	// land between them. The subscriber has re-read once for that loss;
	// it is not told again until the ring loses more.
	lossSent := map[uint32]uint64{}
	// goneSince is when each partition was first seen no longer hosted.
	goneSince := map[uint32]time.Time{}
	for {
		progressed := false
		held := b.Deltas.Partitions()
		for _, pid := range pids {
			// A partition that left this node and whose ring was dropped
			// (merged away and retired, or a replica moved off) has said
			// all it will. Ring would create an empty one again, kept
			// forever; skip it and let the gone check below end the stream.
			if !slices.Contains(held, pid) && !b.Local.Hosts(pid) {
				continue
			}
			// Each Since reports a resync on its own evidence: reported
			// again only if the ring lapped the cursor again, which is
			// exactly when a subscriber must hear it again.
			// Read before Since: a loss that grows in between is then
			// reported again, never swallowed.
			lost := b.Deltas.Ring(pid).EvictedTS()
			es, resync, next := b.Deltas.Ring(pid).Since(cursors[pid], deltaBatchBytes)
			if resync && lost != deltas.Undated && lossSent[pid] == lost {
				resync = false
			}
			if len(es) == 0 && !resync {
				// Time moved (a close) with nothing else to say: tell the
				// consumer, and take the new cursor, or Wait, which wakes
				// on L, would wake at once.
				if next > cursors[pid] {
					if err := send(pid, nil, false, cursors[pid], next); err != nil {
						return err
					}
					cursors[pid] = next
				}
				continue
			}
			undated := resync && len(es) == 0 && b.Deltas.Ring(pid).EvictedTS() == deltas.Undated
			if undated && undatedSent[pid] {
				continue // already told; nothing more until a batch dates the loss
			}
			if err := send(pid, es, resync, cursors[pid], next); err != nil {
				return err
			}
			undatedSent[pid] = undated
			if resync && !undated {
				lossSent[pid] = lost
			}
			before := cursors[pid]
			// Never past L, not even past a loss dated above it: a commit
			// can still land below the loss (see lossSent).
			cursors[pid] = next
			if len(es) > 0 || cursors[pid] != before {
				progressed = true
			}
		}
		if progressed {
			continue
		}
		// Drained: a partition no longer hosted here has said all it will.
		for _, pid := range pids {
			if b.Local.Hosts(pid) {
				delete(goneSince, pid)
				continue
			}
			if t, ok := goneSince[pid]; !ok {
				goneSince[pid] = time.Now()
			} else if time.Since(t) >= nodeGoneGrace {
				return status.Errorf(codes.NotFound, "sampling: partition %d is no longer hosted on node %d", pid, s.opts.Self)
			}
		}
		wctx, cancel := context.WithTimeout(ctx, nodeHostCheckEvery)
		err := b.Deltas.Wait(wctx, cursors)
		cancel()
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return status.FromContextError(err).Err()
		}
	}
}

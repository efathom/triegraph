package sampling

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/deltas"
	"triegraph/internal/kv"
	"triegraph/internal/obs"
	"triegraph/internal/rpc"
)

// hostSet is a Local that hosts a set of partitions the test can change,
// for the delta tests: it samples nothing.
type hostSet struct {
	mu   sync.Mutex
	pids map[uint32]bool
}

func newHostSet(pids ...uint32) *hostSet {
	h := &hostSet{pids: map[uint32]bool{}}
	for _, p := range pids {
		h.pids[p] = true
	}
	return h
}

func (h *hostSet) set(pid uint32, on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pids[pid] = on
}

func (h *hostSet) Hosts(pid uint32) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pids[pid]
}

func (h *hostSet) Hosted() []uint32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []uint32
	for p, on := range h.pids {
		if on {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

func (h *hostSet) Range(uint32) (kv.VIDRange, bool) { return kv.VIDRange{}, false }
func (h *hostSet) Open(context.Context, uint32, []uint16) (LocalSampler, uint64, error) {
	return nil, 0, errors.New("hostSet samples nothing")
}

// mapRouter serves each partition from the node the test names, and lists
// the partitions (with their ranges) the test says the directory holds.
type mapRouter struct {
	mu          sync.Mutex
	serve       map[uint32]uint64
	ranges      map[uint32]kv.VIDRange // listed partitions
	invalidated int
	serves      map[uint32]int // Serve calls per partition
	unreachable bool           // Serve fails as a directory that cannot be read
}

func (r *mapRouter) setUnreachable(on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unreachable = on
}

func newMapRouter() *mapRouter {
	return &mapRouter{serve: map[uint32]uint64{}, ranges: map[uint32]kv.VIDRange{}, serves: map[uint32]int{}}
}

func (r *mapRouter) Route(context.Context, uint64) (uint32, error) { return 1, nil }
func (r *mapRouter) Serve(_ context.Context, pid uint32) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.serves[pid]++
	if r.unreachable {
		return 0, errors.New("directory unreachable")
	}
	n, ok := r.serve[pid]
	if !ok {
		return 0, fmt.Errorf("%w: %d", ErrUnknownPartition, pid)
	}
	return n, nil
}
func (r *mapRouter) Invalidate() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.invalidated++
}
func (r *mapRouter) Partitions(context.Context) ([]PartitionInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []PartitionInfo
	for pid, rg := range r.ranges {
		out = append(out, PartitionInfo{ID: pid, Range: rg})
	}
	slices.SortFunc(out, func(a, b PartitionInfo) int { return int(a.ID) - int(b.ID) })
	return out, nil
}

// place lists pid on node with range [lo, hi).
func (r *mapRouter) place(pid uint32, node uint64, lo, hi uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.serve[pid] = node
	r.ranges[pid] = kv.VIDRange{Lo: lo, Hi: hi}
}

// drop removes pid from the directory, as a merge does.
func (r *mapRouter) drop(pid uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.serve, pid)
	delete(r.ranges, pid)
}

func (r *mapRouter) serveCalls(pid uint32) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.serves[pid]
}

// probe wraps a peer's client: it records every SubscribeDeltas the merger
// opens, can refuse them, can break the live ones, and shows whether each
// was cancelled.
type probe struct {
	rpc.SamplingClient
	mu      sync.Mutex
	reqs    []*rpc.DeltaSubscription
	refuse  bool
	streams []*probeStream
}

type probeStream struct {
	rpc.Sampling_SubscribeDeltasClient
	ctx    context.Context
	cancel context.CancelFunc
	broken atomic.Bool
}

func (s *probeStream) Recv() (*rpc.GraphDelta, error) {
	if s.broken.Load() {
		return nil, status.Error(codes.Unavailable, "probe: broken")
	}
	d, err := s.Sampling_SubscribeDeltasClient.Recv()
	if s.broken.Load() {
		return nil, status.Error(codes.Unavailable, "probe: broken")
	}
	return d, err
}

func (p *probe) SubscribeDeltas(ctx context.Context, req *rpc.DeltaSubscription, opts ...grpc.CallOption) (rpc.Sampling_SubscribeDeltasClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reqs = append(p.reqs, proto.Clone(req).(*rpc.DeltaSubscription))
	if p.refuse {
		return nil, status.Error(codes.Unavailable, "probe: refused")
	}
	sctx, cancel := context.WithCancel(ctx)
	st, err := p.SamplingClient.SubscribeDeltas(sctx, req, opts...)
	if err != nil {
		cancel()
		return nil, err
	}
	ps := &probeStream{Sampling_SubscribeDeltasClient: st, ctx: sctx, cancel: cancel}
	p.streams = append(p.streams, ps)
	return ps, nil
}

func (p *probe) setRefuse(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuse = on
}

func (p *probe) requests() []*rpc.DeltaSubscription {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.reqs)
}

func (p *probe) breakAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.streams {
		s.broken.Store(true)
		s.cancel()
	}
}

// live counts the streams whose context the merger has not cancelled.
func (p *probe) live() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, s := range p.streams {
		if s.ctx.Err() == nil {
			n++
		}
	}
	return n
}

// mergeRig is two nodes: node 1, the one subscribed to, hosts partition 1;
// node 2, a peer behind a probe, hosts partition 2.
type mergeRig struct {
	svc       *Service
	cl        rpc.SamplingClient
	selfHub   *deltas.Hub
	selfHosts *hostSet
	peerHub   *deltas.Hub
	peerHosts *hostSet
	peer      *probe
	router    *mapRouter

	mu    sync.Mutex
	extra map[uint64]*rigPeer // more peers, by node
}

// rigPeer is one more peer node, behind its own probe.
type rigPeer struct {
	hub   *deltas.Hub
	hosts *hostSet
	probe *probe
}

// addPeer starts another peer node hosting pids.
func (r *mergeRig) addPeer(t *testing.T, node uint64, pids ...uint32) *rigPeer {
	t.Helper()
	p := &rigPeer{hub: deltas.NewHub(0), hosts: newHostSet(pids...)}
	svc := newService(p.hosts, r.router, Options{Self: node},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: p.hub} })
	p.probe = &probe{SamplingClient: startService(t, svc)}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.extra[node] = p
	return p
}

// testMergeTimings scales the directory timings down: the test directory
// has no cache.
var testMergeTimings = mergeTimings{dirEvery: 100 * time.Millisecond, dirTTL: 50 * time.Millisecond, grace: 200 * time.Millisecond, soloFor: 10 * time.Second}

func newMergeRig(t *testing.T) *mergeRig {
	t.Helper()
	return newMergeRigTimed(t, testMergeTimings)
}

func newMergeRigTimed(t *testing.T, timings mergeTimings) *mergeRig {
	t.Helper()
	r := &mergeRig{
		selfHub: deltas.NewHub(0), selfHosts: newHostSet(1),
		peerHub: deltas.NewHub(0), peerHosts: newHostSet(2),
		router: newMapRouter(), extra: map[uint64]*rigPeer{},
	}
	r.router.place(1, 1, 0, 1000)
	r.router.place(2, 2, 1000, 2000)
	peerSvc := newService(r.peerHosts, r.router, Options{Self: 2},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: r.peerHub} })
	r.peer = &probe{SamplingClient: startService(t, peerSvc)}
	r.svc = newService(r.selfHosts, r.router, Options{Self: 1}, func(b *Binding) {
		b.Deltas = fakeDeltas{hub: r.selfHub}
		b.Peer = func(node uint64) (rpc.SamplingClient, error) {
			if node == 2 {
				return r.peer, nil
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if p := r.extra[node]; p != nil {
				return p.probe, nil
			}
			return nil, status.Errorf(codes.Unavailable, "no node %d", node)
		}
	})
	r.svc.merge = timings
	r.cl = startService(t, r.svc)
	return r
}

// reader drains a merged stream into a channel so a test can wait on it
// with a timeout.
type reader struct {
	ch  chan *rpc.GraphDelta
	err chan error
}

func (r *mergeRig) subscribe(t *testing.T, ctx context.Context, req *rpc.DeltaSubscription) *reader {
	t.Helper()
	stream, err := r.cl.SubscribeDeltas(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	rd := &reader{ch: make(chan *rpc.GraphDelta, 1024), err: make(chan error, 1)}
	go func() {
		for {
			d, err := stream.Recv()
			if err != nil {
				rd.err <- err
				return
			}
			rd.ch <- d
		}
	}()
	return rd
}

// until reads deltas until done says so, failing after the timeout. Every
// delta read is passed to done, and returned.
func (rd *reader) until(t *testing.T, what string, timeout time.Duration, done func(*rpc.GraphDelta) bool) []*rpc.GraphDelta {
	t.Helper()
	var got []*rpc.GraphDelta
	deadline := time.After(timeout)
	for {
		select {
		case d := <-rd.ch:
			got = append(got, d)
			if done(d) {
				return got
			}
		case err := <-rd.err:
			t.Fatalf("waiting for %s: the stream ended: %v", what, err)
		case <-deadline:
			t.Fatalf("timed out waiting for %s; read %v", what, got)
		}
	}
}

// within reads whatever arrives for d.
func (rd *reader) within(t *testing.T, d time.Duration) []*rpc.GraphDelta {
	t.Helper()
	var got []*rpc.GraphDelta
	deadline := time.After(d)
	for {
		select {
		case m := <-rd.ch:
			got = append(got, m)
		case err := <-rd.err:
			t.Fatalf("the stream ended: %v", err)
		case <-deadline:
			return got
		}
	}
}

func edgeAt(ts, src uint64) []deltas.Entry {
	return []deltas.Entry{{TS: ts, Src: src, Dst: src + 1, EType: 3}}
}

// edgeTS is the ts of a delta carrying edges, 0 for any other.
func edgeTS(d *rpc.GraphDelta) uint64 {
	if len(d.GetInserted())+len(d.GetDeleted()) == 0 {
		return 0
	}
	return d.GetTs()
}

// srcs lists the sources of the edges a delta inserts. The tests write
// each edge from a source equal to its ts, and one delta may carry several
// timestamps' changes.
func srcs(t *testing.T, d *rpc.GraphDelta) []uint64 {
	t.Helper()
	if len(d.GetInserted()) == 0 {
		return nil
	}
	ins, err := DecodeEdges(d.GetInserted())
	if err != nil {
		t.Fatal(err)
	}
	var out []uint64
	for _, e := range ins {
		out = append(out, e.Src)
	}
	return out
}

func hasSrc(t *testing.T, src uint64) func(*rpc.GraphDelta) bool {
	return func(d *rpc.GraphDelta) bool { return slices.Contains(srcs(t, d), src) }
}

// watermarks checks the watermarks in got never regress and never pass
// limit, and returns the last (0 if none).
func watermarks(t *testing.T, got []*rpc.GraphDelta, limit uint64) uint64 {
	t.Helper()
	var last uint64
	for _, d := range got {
		w := d.GetWatermark()
		if w == 0 {
			continue
		}
		if w < last {
			t.Fatalf("watermark regressed: %d after %d", w, last)
		}
		if w > limit {
			t.Fatalf("watermark %d passed %d, the lowest partition's closed_ts", w, limit)
		}
		last = w
	}
	return last
}

func TestTheWatermarkIsTheMinimumClosedTs(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100}) // every partition, one of them remote
	r.selfHub.Ring(1).Append(edgeAt(120, 1))
	r.peerHub.Ring(2).Append(edgeAt(110, 7))
	got := rd.until(t, "watermark 110", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() == 110 })
	// It holds at the slower partition, however long the other has been ahead.
	got = append(got, rd.within(t, 300*time.Millisecond)...)
	watermarks(t, got, 110)
	r.peerHub.Ring(2).Append(edgeAt(130, 7))
	more := rd.until(t, "watermark 120", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() == 120 })
	got = append(got, more...)
	watermarks(t, got, 120)
	seen := map[uint64]uint32{}
	for _, d := range got {
		if ts := edgeTS(d); ts != 0 {
			seen[ts] = d.GetPartitionId()
		}
	}
	if seen[110] != 2 || seen[120] != 1 || seen[130] != 2 {
		t.Errorf("edges seen (ts -> partition) %v, want 110 and 130 from partition 2, 120 from partition 1", seen)
	}
}

func TestADownSourceHoldsTheWatermark(t *testing.T) {
	r := newMergeRig(t)
	r.peer.setRefuse(true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	r.selfHub.Ring(1).Append(edgeAt(150, 1))
	got := rd.within(t, 1500*time.Millisecond)
	watermarks(t, got, 100)
	if n := len(r.peer.requests()); n < 3 {
		t.Fatalf("the refused peer was asked %d times in 1.5 s, want it retried with backoff", n)
	}
	// Back up: the partition is opened at its cursor and the watermark moves.
	r.peer.setRefuse(false)
	r.peerHub.Ring(2).Append(edgeAt(140, 7))
	more := rd.until(t, "watermark 140", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() == 140 })
	if !slices.ContainsFunc(more, func(d *rpc.GraphDelta) bool { return edgeTS(d) == 140 }) {
		t.Errorf("the watermark passed 140 before the edge at 140 arrived: %v", more)
	}
	for _, q := range r.peer.requests() {
		if !q.GetLocal() || q.GetSinceTs() != 100 || !slices.Equal(q.GetPartitionIds(), []uint32{2}) {
			t.Errorf("peer asked %v, want a local subscription to partition 2 from its cursor 100", q)
		}
	}
}

func TestASplitOpensTheChildAtTheSplitTimestamp(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{2}})
	// Partition 2 splits at ts 105; its child 3 lives on the same peer and
	// its ring is born there at the split.
	r.peerHosts.set(3, true)
	r.router.place(3, 2, 1500, 2000)
	r.peerHub.Apply(deltas.Batch{PID: 3, TS: 105, NewestTS: 105, Topology: &deltas.Topology{Kind: deltas.TopologyBorn, Other: 2, At: 5000}})
	r.peerHub.Apply(deltas.Batch{PID: 2, TS: 105, NewestTS: 105, Topology: &deltas.Topology{Kind: deltas.TopologySplit, Other: 3, At: 5000}})
	rd.until(t, "the split", 5*time.Second, func(d *rpc.GraphDelta) bool {
		tp := d.GetTopology()
		return tp != nil && tp.GetKind() == rpc.TopologyEvent_SPLIT && tp.GetOther() == 3 && d.GetTs() == 105 && d.GetPartitionId() == 2
	})
	r.peerHub.Ring(3).Append(edgeAt(106, 5001))
	r.peerHub.Ring(2).Append(edgeAt(107, 7))
	got := rd.until(t, "watermark 106", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 106 })
	if !slices.ContainsFunc(got, func(d *rpc.GraphDelta) bool { return d.GetPartitionId() == 3 && edgeTS(d) == 106 }) {
		t.Errorf("the child's write at 106 was not delivered before the watermark passed it: %v", got)
	}
	for _, d := range got {
		if d.GetResync() {
			t.Errorf("a child opened at the split resynced: %v", d)
		}
	}
	var child []*rpc.DeltaSubscription
	for _, q := range r.peer.requests() {
		if slices.Contains(q.GetPartitionIds(), 3) {
			child = append(child, q)
		}
	}
	if len(child) != 1 || child[0].GetSinceTs() != 105 || !child[0].GetLocal() {
		t.Errorf("child subscriptions %v, want one local one from the split's ts 105", child)
	}
}

func TestAMergeRetiresTheDonorAfterTheAcceptorPassesIt(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	r.selfHub.Ring(1).Append(edgeAt(105, 1))
	// The donor (2, remote) is merged into the acceptor (1, local) at 110;
	// the donor reports it first, the acceptor has not got there yet.
	r.peerHub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	got := rd.until(t, "the merge on the donor", 5*time.Second, func(d *rpc.GraphDelta) bool {
		return d.GetTopology().GetKind() == rpc.TopologyEvent_MERGED_INTO && d.GetPartitionId() == 2
	})
	got = append(got, rd.within(t, 300*time.Millisecond)...)
	watermarks(t, got, 105)
	if r.peer.live() != 1 {
		t.Fatalf("the donor's stream closed before the acceptor passed the merge")
	}
	r.selfHub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	r.selfHub.Ring(1).Append(edgeAt(120, 1))
	// Past 110 only if the donor no longer counts: its closed_ts stays 110.
	rd.until(t, "watermark 120", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() == 120 })
	deadline := time.Now().Add(5 * time.Second)
	for r.peer.live() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if r.peer.live() != 0 {
		t.Error("the retired donor's peer stream was left open")
	}
}

func TestABrokenPeerSourceResumesAtItsCursorWithoutLossOrRepeat(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{2}})
	r.peerHub.Ring(2).Append(edgeAt(101, 101))
	r.peerHub.Ring(2).Append(edgeAt(102, 102))
	got := rd.until(t, "edge 102", 5*time.Second, hasSrc(t, 102))
	r.peer.breakAll()
	r.peerHub.Ring(2).Append(edgeAt(103, 103))
	r.peerHub.Ring(2).Append(edgeAt(104, 104))
	got = append(got, rd.until(t, "edge 104", 5*time.Second, hasSrc(t, 104))...)
	var seen []uint64
	for _, d := range got {
		seen = append(seen, srcs(t, d)...)
	}
	if !slices.Equal(seen, []uint64{101, 102, 103, 104}) {
		t.Errorf("edges arrived as %v, want 101..104 exactly once each", seen)
	}
	reqs := r.peer.requests()
	if len(reqs) != 2 || reqs[1].GetSinceTs() != 102 {
		t.Errorf("peer subscriptions %v, want a second one from the cursor 102", reqs)
	}
}

func TestAResumeFromZeroResyncsEachPartitionOnce(t *testing.T) {
	r := newMergeRig(t)
	// Both rings were born at 50 and have closed through 120; the snapshot
	// to re-read from is fakeDeltas' 100.
	r.selfHub.Reset(1, 50)
	r.peerHub.Reset(2, 50)
	r.selfHub.Apply(deltas.Batch{PID: 1, TS: 120, NewestTS: 120})
	r.peerHub.Apply(deltas.Batch{PID: 2, TS: 120, NewestTS: 120})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 0})
	got := rd.within(t, 1500*time.Millisecond)
	// A resync holds its partition at the snapshot it re-reads from.
	watermarks(t, got, 100)
	r.selfHub.Ring(1).Append(edgeAt(130, 1))
	r.peerHub.Ring(2).Append(edgeAt(130, 7))
	got = append(got, rd.until(t, "watermark 130", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() == 130 })...)
	got = append(got, rd.within(t, 300*time.Millisecond)...)
	watermarks(t, got, 130)
	resyncs := map[uint32]int{}
	for _, d := range got {
		if d.GetResync() {
			resyncs[d.GetPartitionId()]++
			if d.GetSnapshotTs() != 100 {
				t.Errorf("resync %v, want snapshot_ts 100", d)
			}
		}
	}
	if resyncs[1] != 1 || resyncs[2] != 1 {
		t.Errorf("resyncs per partition %v, want exactly one each", resyncs)
	}
}

func TestASlowSubscriberIsDroppedAndResumesLossless(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b, err := r.svc.bound()
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan *rpc.GraphDelta, 1024)
	var slow atomic.Bool
	release := make(chan struct{})
	send := func(d *rpc.GraphDelta) error {
		return sendWithin(ctx, 100*time.Millisecond, "test-merged", func() error {
			if slow.Load() {
				<-release
			}
			out <- d
			return nil
		})
	}
	errc := make(chan error, 1)
	go func() { errc <- r.svc.mergedDeltas(ctx, b, &rpc.DeltaSubscription{SinceTs: 100}, send) }()
	r.selfHub.Ring(1).Append(edgeAt(101, 101))
	r.peerHub.Ring(2).Append(edgeAt(102, 102))
	var w uint64
	for deadline := time.After(5 * time.Second); w < 101; {
		select {
		case d := <-out:
			w = max(w, d.GetWatermark())
		case <-deadline:
			t.Fatalf("no watermark past 101 (at %d)", w)
		}
	}
	slow.Store(true)
	r.peerHub.Ring(2).Append(edgeAt(103, 103))
	select {
	case err := <-errc:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("a stuck subscriber ended the merge with %v, want RESOURCE_EXHAUSTED", err)
		}
		// Counted, so an operator (and a test that needs the drop to have
		// happened) can see a trainer that could not keep up.
		if n := testutil.ToFloat64(obs.DeltaSubscribersDropped.WithLabelValues("test-merged")); n != 1 {
			t.Errorf("dropped subscribers counted %v, want 1", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a stuck subscriber was not dropped")
	}
	close(release)
	if n := r.peer.live(); n != 0 {
		t.Errorf("%d peer streams still open after the subscriber was dropped", n)
	}
	// Changes while it was away, then a resume from its last watermark.
	r.selfHub.Ring(1).Append(edgeAt(104, 104))
	r.peerHub.Ring(2).Append(edgeAt(105, 105))
	r.selfHub.Ring(1).Append(edgeAt(106, 106))
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: w})
	got := rd.until(t, "watermark 105", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 105 })
	seen := map[uint64]bool{}
	for _, d := range got {
		for _, src := range srcs(t, d) {
			seen[src] = true
		}
	}
	for ts := w + 1; ts <= 105; ts++ {
		if !seen[ts] {
			t.Errorf("the change at %d, after the watermark %d it resumed from, was lost (seen %v)", ts, w, seen)
		}
	}
}

// A partition that leaves the node ends the per-node stream NOT_FOUND, so
// a merger re-routes it -- but only after the event recorded just after it
// left (a merge marks the donor retiring an instant before its ring hears
// of the merge) has been delivered.
func TestAPartitionThatLeavesEndsTheLocalStreamAfterItsLastEvent(t *testing.T) {
	hub := deltas.NewHub(0)
	hosts := newHostSet(2)
	svc := newService(hosts, newMapRouter(), Options{Self: 2},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: hub} })
	cl := startService(t, svc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := cl.SubscribeDeltas(ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{2}, Local: true})
	if err != nil {
		t.Fatal(err)
	}
	hub.Ring(2).Append(edgeAt(101, 101))
	if d, err := stream.Recv(); err != nil || edgeTS(d) != 101 {
		t.Fatalf("first delta %v, %v", d, err)
	}
	hosts.set(2, false)
	time.Sleep(50 * time.Millisecond)
	hub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	sawMerge := false
	for {
		d, err := stream.Recv()
		if err != nil {
			if status.Code(err) != codes.NotFound {
				t.Fatalf("the stream of a departed partition ended %v, want NOT_FOUND", err)
			}
			break
		}
		if d.GetTopology().GetKind() == rpc.TopologyEvent_MERGED_INTO {
			sawMerge = true
		}
	}
	if !sawMerge {
		t.Error("the stream ended before delivering the merge recorded just after the partition left")
	}
}

// The donor's serving peer is down across the whole merge, so its source
// never sees MERGED_INTO. The acceptor's MERGED_FROM says where the donor
// went; an acceptor replica (node 3) still holds the donor's ring for its
// retention window, and the merger reads the donor's tail from there:
// every pre-seal donor write arrives before the watermark passes it.
func TestAMergeMissedWhileTheDonorWasDownIsCaughtUpFromTheRetainedRing(t *testing.T) {
	r := newMergeRig(t)
	r.peer.setRefuse(true)
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	r.router.place(1, 3, 0, 1000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	rd.within(t, 300*time.Millisecond) // the subscription has read the directory with the donor in it
	// Node 3 applied the merge: the donor's ring keeps its tail through
	// the event, and node 3 no longer hosts the donor.
	n3.hub.Ring(2).Append(edgeAt(101, 101))
	n3.hub.Ring(2).Append(edgeAt(102, 102))
	n3.hub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	n3.hub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	var w uint64
	seen := map[uint64]bool{}
	for _, d := range got {
		w = max(w, d.GetWatermark())
		for _, src := range srcs(t, d) {
			if src <= w {
				t.Errorf("the write at %d arrived after the watermark passed it (%d)", src, w)
			}
			seen[src] = true
		}
	}
	if !seen[101] || !seen[102] {
		t.Errorf("pre-seal donor writes seen %v, want 101 and 102 from the retained ring", seen)
	}
}

// As above, but no node still has the donor's ring: the merger tells the
// trainer to re-read the donor's former range from the merge on, then
// lets the donor go.
func TestAMergeWhoseRetainedRingIsGoneResyncsTheDonorsRange(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(2, false) // the donor is gone from its peer, ring and all
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	r.router.place(1, 3, 0, 1000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	rd.within(t, 300*time.Millisecond) // the directory has recorded the donor's range
	n3.hub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	var w uint64
	resynced := false
	for _, d := range got {
		if d.GetResync() && d.GetPartitionId() == 2 {
			if w > 110 {
				t.Errorf("the donor's resync came after the watermark passed the merge (%d)", w)
			}
			if rg := d.GetRange(); rg.GetLo() != 1000 || rg.GetHi() != 2000 || d.GetSnapshotTs() < 110 {
				t.Errorf("donor resync %v, want range [1000,2000) from a snapshot at or after the merge at 110", d)
			}
			resynced = true
		}
		w = max(w, d.GetWatermark())
	}
	if !resynced {
		t.Errorf("no resync for the donor whose tail no node holds: %v", got)
	}
}

// A merged-stream subscription that starts after the donor was retired from
// the directory never listed it: only the acceptor's MERGED_FROM says the
// donor's changes in (since_ts, merge] are still owed. They come from the
// donor's retained ring.
func TestASubscriptionStartedAfterTheDonorWasRetiredReadsItsTailFromTheRetainedRing(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(2, false)
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	n3.hub.Ring(2).Append(edgeAt(101, 101))
	n3.hub.Ring(2).Append(edgeAt(102, 102))
	n3.hub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	n3.hub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	seen := map[uint64]bool{}
	for _, d := range got {
		for _, src := range srcs(t, d) {
			seen[src] = true
		}
		if d.GetResync() {
			t.Errorf("a resync although the donor's ring was there: %v", d)
		}
	}
	if !seen[101] || !seen[102] {
		t.Errorf("the donor's changes seen %v, want 101 and 102 from its retained ring", seen)
	}
}

// As above with no ring anywhere: the donor's range is re-read, and the
// resync names a real range, never the whole keyspace.
func TestASubscriptionStartedAfterTheDonorWasRetiredResyncsItsRangeWhenNoRingIsLeft(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(2, false)
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	n3.hub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	resynced := false
	for _, d := range got {
		if d.GetResync() && d.GetPartitionId() == 2 {
			rg := d.GetRange()
			if rg.GetHi() == 0 || rg.GetLo() > 1000 || rg.GetHi() < 2000 || d.GetSnapshotTs() < 110 {
				t.Errorf("donor resync %v, want a bounded range covering [1000,2000) from at or after the merge at 110", d)
			}
			resynced = true
		}
	}
	if !resynced {
		t.Errorf("no resync for a donor retired before the subscription, with no ring: %v", got)
	}
}

// A partition the directory starts listing mid-stream counts toward the
// watermark from the moment it is listed, at the cursor it will open
// from, not only once its source is up.
func TestAPartitionTheDirectoryListsHoldsTheWatermarkUntilItIsOpened(t *testing.T) {
	timings := testMergeTimings
	timings.grace = time.Second // listed, read, and still not opened for a while
	r := newMergeRigTimed(t, timings)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	r.selfHub.Ring(1).Append(edgeAt(110, 110))
	r.peerHub.Ring(2).Append(edgeAt(110, 1110))
	got := rd.until(t, "watermark 110", 5*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 110 })
	r.peerHosts.set(3, true)
	r.peerHub.Ring(3).Append(edgeAt(130, 1530))
	r.peerHub.Apply(deltas.Batch{PID: 3, TS: 150, NewestTS: 150})
	r.router.place(3, 2, 1500, 2000)
	time.Sleep(3 * timings.dirEvery) // read, listed, inside the grace
	r.selfHub.Ring(1).Append(edgeAt(150, 150))
	r.peerHub.Ring(2).Append(edgeAt(150, 1150))
	got = append(got, rd.until(t, "watermark 150", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 150 })...)
	seen := false
	for _, d := range got {
		seen = seen || slices.Contains(srcs(t, d), 1530)
		if w := d.GetWatermark(); w >= 130 && !seen {
			t.Fatalf("the watermark reached %d before the listed partition's write at 130 arrived", w)
		}
	}
}

// Until a directory read that began a cache TTL after the subscription,
// the watermark does not pass since_ts: an earlier read may predate a
// partition PD has only just adopted.
func TestTheWatermarkWaitsForADirectoryReadPastTheCacheTTL(t *testing.T) {
	timings := testMergeTimings
	timings.dirTTL = 600 * time.Millisecond
	r := newMergeRigTimed(t, timings)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	r.selfHub.Ring(1).Append(edgeAt(150, 150))
	r.peerHub.Ring(2).Append(edgeAt(150, 1150))
	rd.until(t, "watermark 150", 5*time.Second, func(d *rpc.GraphDelta) bool {
		if w := d.GetWatermark(); w > 100 && time.Since(start) < timings.dirTTL {
			t.Fatalf("watermark %d %s into the subscription, before a read past the %s TTL", w, time.Since(start), timings.dirTTL)
		}
		return d.GetWatermark() >= 150
	})
}

// One partition leaving a node ends that node's grouped stream; its
// neighbour stays on the node it was streaming from -- the directory is
// not asked about it, and it does not resync -- while the departed one is
// found on its new node.
func TestAPartitionLeavingANodeKeepsItsNeighbourOnThatNode(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(3, true)
	r.router.place(2, 2, 1000, 1500)
	r.router.place(3, 2, 1500, 2000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{2, 3}})
	r.peerHub.Ring(2).Append(edgeAt(101, 1101))
	r.peerHub.Ring(3).Append(edgeAt(102, 1502))
	got := rd.until(t, "both partitions", 5*time.Second, hasSrc(t, 1502))
	if reqs := r.peer.requests(); len(reqs) != 1 || !slices.Equal(reqs[0].GetPartitionIds(), []uint32{2, 3}) {
		t.Fatalf("peer subscriptions %v, want one covering both", reqs)
	}
	serves := r.router.serveCalls(2)
	// 3 moves to this node; the directory now names a dead node for 2, so
	// a re-route of 2 through it would stall.
	r.selfHosts.set(3, true)
	r.selfHub.Ring(3).Append(edgeAt(103, 1503))
	r.router.place(3, 1, 1500, 2000)
	r.router.place(2, 7, 1000, 1500)
	r.peerHosts.set(3, false)
	r.peerHub.Ring(2).Append(edgeAt(104, 1104))
	r.selfHub.Ring(3).Append(edgeAt(105, 1505))
	got = append(got, rd.until(t, "the moved partition on its new node", 10*time.Second, hasSrc(t, 1505))...)
	// The neighbour, still streaming, moves the watermark past both.
	r.peerHub.Ring(2).Append(edgeAt(106, 1106))
	got = append(got, rd.until(t, "watermark 105", 10*time.Second, func(d *rpc.GraphDelta) bool {
		return d.GetWatermark() >= 105
	})...)
	seen := map[uint64]bool{}
	for _, d := range got {
		if d.GetResync() {
			t.Errorf("a resync after the move: %v", d)
		}
		for _, src := range srcs(t, d) {
			seen[src] = true
		}
	}
	for _, src := range []uint64{1101, 1502, 1503, 1104, 1505, 1106} {
		if !seen[src] {
			t.Errorf("write %d lost (seen %v)", src, seen)
		}
	}
	if n := r.router.serveCalls(2); n != serves {
		t.Errorf("the neighbour was re-routed through the directory (%d Serve calls after the move)", n-serves)
	}
}

// An explicitly named partition the directory has never listed ends the
// stream NOT_FOUND once a directory read confirms it, rather than holding
// the watermark forever.
func TestAnExplicitPartitionTheDirectoryNeverListedEndsTheStream(t *testing.T) {
	r := newMergeRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100, PartitionIds: []uint32{9}})
	select {
	case err := <-rd.err:
		if status.Code(err) != codes.NotFound {
			t.Fatalf("stream ended %v, want NOT_FOUND", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a partition no directory read lists held the stream open")
	}
}

// A merge the merger learns of only from the directory -- the donor gone,
// its range now inside the acceptor's, no MERGED_FROM seen -- still finds
// the donor's tail on an acceptor replica's retained ring.
func TestAMergeSeenOnlyInTheDirectoryFindsTheRetainedRing(t *testing.T) {
	r := newMergeRig(t)
	r.peer.setRefuse(true)
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	r.router.place(1, 3, 0, 1000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	rd.within(t, 300*time.Millisecond)
	n3.hub.Ring(2).Append(edgeAt(101, 101))
	n3.hub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	// The acceptor's ring says nothing of the merge (it lapped past it).
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	seen := false
	for _, d := range got {
		seen = seen || slices.Contains(srcs(t, d), 101)
		if d.GetResync() {
			t.Errorf("a resync although the donor's ring was there: %v", d)
		}
	}
	if !seen {
		t.Error("the donor's pre-seal write was not read from the retained ring")
	}
}

// As above with no ring anywhere and no merge ts: the donor's range is
// re-read from what the acceptor has delivered since, and the watermark
// moves on rather than waiting forever.
func TestAMergeSeenOnlyInTheDirectoryWithNoRingResyncsAndMovesOn(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(2, false)
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	r.router.place(1, 3, 0, 1000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	rd.within(t, 300*time.Millisecond)
	r.router.drop(2)
	r.router.place(1, 3, 0, 2000)
	rd.within(t, 300*time.Millisecond) // the directory has shown the widened acceptor
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	got := rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })
	resynced := false
	for _, d := range got {
		if d.GetResync() && d.GetPartitionId() == 2 {
			if rg := d.GetRange(); rg.GetLo() != 1000 || rg.GetHi() != 2000 || d.GetSnapshotTs() < 120 {
				t.Errorf("donor resync %v, want range [1000,2000) from what the acceptor had delivered (120)", d)
			}
			resynced = true
		}
	}
	if !resynced {
		t.Errorf("no resync for a donor merged away with no ring left: %v", got)
	}
}

// A directory that cannot be read is not an answer: a donor whose acceptor
// is known keeps looking for its tail rather than giving up on it.
func TestAnUnreachableDirectoryIsRetriedNotTakenAsGone(t *testing.T) {
	r := newMergeRig(t)
	r.peerHosts.set(2, false) // its old node refuses it
	r.selfHosts.set(1, false)
	n3 := r.addPeer(t, 3, 1)
	r.router.place(1, 3, 0, 1000)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rd := r.subscribe(t, ctx, &rpc.DeltaSubscription{SinceTs: 100})
	rd.within(t, 300*time.Millisecond)
	r.router.setUnreachable(true)
	n3.hub.Ring(2).Append(edgeAt(101, 101))
	n3.hub.Apply(deltas.Batch{PID: 2, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedInto, Other: 1}})
	n3.hub.Apply(deltas.Batch{PID: 1, TS: 110, NewestTS: 110, Topology: &deltas.Topology{Kind: deltas.TopologyMergedFrom, Other: 2}})
	n3.hub.Ring(1).Append(edgeAt(120, 120))
	got := rd.within(t, 700*time.Millisecond)
	r.router.setUnreachable(false)
	got = append(got, rd.until(t, "watermark 120", 10*time.Second, func(d *rpc.GraphDelta) bool { return d.GetWatermark() >= 120 })...)
	seen := false
	for _, d := range got {
		seen = seen || slices.Contains(srcs(t, d), 101)
		if d.GetResync() {
			t.Errorf("an unreachable directory was taken as the donor being gone: %v", d)
		}
	}
	if !seen {
		t.Error("the donor's tail was not read once the directory was back")
	}
}

// newTestMerger is a merger driven by hand, for the decisions that are hard
// to reach through a stream at a chosen moment. It sends into sent.
func newTestMerger(t *testing.T, timings mergeTimings, sent *[]*rpc.GraphDelta) *merger {
	t.Helper()
	svc := NewService(Options{Self: 1})
	svc.merge = timings
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &merger{
		s: svc, b: Binding{Local: newHostSet(), Router: newMapRouter(), Deltas: fakeDeltas{hub: deltas.NewHub(0)}},
		req: &rpc.DeltaSubscription{SinceTs: 100}, ctx: ctx, wg: &sync.WaitGroup{}, t: timings,
		send: func(d *rpc.GraphDelta) error { *sent = append(*sent, d); return nil },
		msgs: make(chan mergeMsg, mergeQueue),
		all:  true, start: time.Now(),
		parts: map[uint32]*mergePart{}, retired: map[uint32]bool{}, uncovered: map[uint32]time.Time{},
		listed: map[uint32]bool{}, dirResults: make(chan dirRead, 1), routed: make(chan []routeRes, 1),
	}
}

// following gives the merger a live source for pid at cursor, and returns it.
func following(m *merger, pid uint32, cursor uint64) *mergeSource {
	m.add(pid, cursor)
	src := &mergeSource{node: 3, pids: []uint32{pid}, cancel: func() {}}
	m.parts[pid].src = src
	return src
}

// A merge seen only in the directory is re-read from a snapshot only once
// the acceptor has made a fresh promise: a closed_ts past what it had
// delivered when the directory showed the merge. Any message from it is
// not enough -- a lagging replica may still be answering from before the
// merge.
func TestADirectoryOnlyMergeWaitsForAFreshPromiseFromTheAcceptor(t *testing.T) {
	var sent []*rpc.GraphDelta
	m := newTestMerger(t, testMergeTimings, &sent)
	acc := following(m, 1, 105)
	m.add(2, 100)
	both := []PartitionInfo{{ID: 1, Range: kv.VIDRange{Lo: 0, Hi: 1000}}, {ID: 2, Range: kv.VIDRange{Lo: 1000, Hi: 2000}}}
	if err := m.applyDirectory(dirRead{infos: both, started: m.start}); err != nil {
		t.Fatal(err)
	}
	if err := m.applyDirectory(dirRead{infos: []PartitionInfo{{ID: 1, Range: kv.VIDRange{Lo: 0, Hi: 2000}}}, started: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if p := m.parts[2]; !p.mergeKnown || p.acceptor != 1 {
		t.Fatalf("donor after the directory dropped it: %+v, want its merge into 1 known", p)
	}
	time.Sleep(time.Millisecond)
	// The acceptor speaks, but promises nothing past what it had promised.
	if err := m.handle(mergeMsg{src: acc, d: &rpc.GraphDelta{PartitionId: 1, ClosedTs: 105}}); err != nil {
		t.Fatal(err)
	}
	if ts, ok := m.loseTS(m.parts[2]); ok {
		t.Fatalf("loseTS = %d after a stale promise from the acceptor, want to wait for a fresh one", ts)
	}
	if err := m.handle(mergeMsg{src: acc, d: &rpc.GraphDelta{PartitionId: 1, ClosedTs: 130}}); err != nil {
		t.Fatal(err)
	}
	if ts, ok := m.loseTS(m.parts[2]); !ok || ts != 130 {
		t.Fatalf("loseTS = %d, %v after the acceptor promised 130, want 130", ts, ok)
	}
}

// A donor whose acceptor has itself gone (merged on and retired) follows
// whichever listed partition now covers the donor's range; with none, it
// is re-read at once (snapshot 0: refresh the range's owner).
func TestALostDonorWhoseAcceptorIsGoneFollowsTheRangesOwner(t *testing.T) {
	var sent []*rpc.GraphDelta
	m := newTestMerger(t, testMergeTimings, &sent)
	m.add(2, 100)
	p := m.parts[2]
	p.mergeKnown, p.acceptor, p.knownAt = true, 1, time.Now()
	p.rng, p.hasRange = kv.VIDRange{Lo: 1000, Hi: 2000}, true
	m.retired[1] = true
	// The last directory read lists 3 over the donor's range.
	if err := m.applyDirectory(dirRead{infos: []PartitionInfo{{ID: 3, Range: kv.VIDRange{Lo: 0, Hi: 3000}}}, started: m.start}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.loseTS(p); ok {
		t.Fatal("loseTS answered before the range's new owner had promised anything")
	}
	if p.acceptor != 3 || m.parts[3] == nil {
		t.Fatalf("donor's acceptor %d (followed: %v), want 3, followed", p.acceptor, m.parts[3] != nil)
	}
	m.parts[3].cursor = 140
	if ts, ok := m.loseTS(p); !ok || ts != 140 {
		t.Fatalf("loseTS = %d, %v, want the new owner's 140", ts, ok)
	}
	// No partition covers it at all: re-read now, from a refreshed snapshot.
	m.add(4, 100)
	q := m.parts[4]
	q.mergeKnown, q.acceptor, q.knownAt = true, 9, time.Now()
	q.rng, q.hasRange = kv.VIDRange{Lo: 5000, Hi: 6000}, true
	m.retired[9] = true
	if ts, ok := m.loseTS(q); !ok || ts != 0 {
		t.Fatalf("loseTS = %d, %v for a donor no listed partition covers, want 0 at once", ts, ok)
	}
}

// A partition put on a stream of its own (its shared stream was refused)
// may share again once it has delivered cleanly for soloFor.
func TestASoloPartitionRegroupsAfterServingCleanly(t *testing.T) {
	var sent []*rpc.GraphDelta
	timings := testMergeTimings
	timings.soloFor = 50 * time.Millisecond
	m := newTestMerger(t, timings, &sent)
	src := following(m, 2, 100)
	p := m.parts[2]
	p.solo, p.soloAt = true, time.Now()
	if err := m.handle(mergeMsg{src: src, d: &rpc.GraphDelta{PartitionId: 2, ClosedTs: 101}}); err != nil {
		t.Fatal(err)
	}
	if !p.solo {
		t.Fatal("solo cleared on its first delivery")
	}
	time.Sleep(60 * time.Millisecond)
	if err := m.handle(mergeMsg{src: src, d: &rpc.GraphDelta{PartitionId: 2, ClosedTs: 102}}); err != nil {
		t.Fatal(err)
	}
	if p.solo {
		t.Fatal("solo still set after soloFor of clean delivery")
	}
}

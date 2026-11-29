package sampling

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/deltas"
	"triegraph/internal/kv"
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
// the partitions the test says the directory holds.
type mapRouter struct {
	mu          sync.Mutex
	serve       map[uint32]uint64
	parts       []uint32
	invalidated int
}

func (r *mapRouter) Route(context.Context, uint64) (uint32, error) { return 1, nil }
func (r *mapRouter) Serve(_ context.Context, pid uint32) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.serve[pid]
	if !ok {
		return 0, errors.New("not in the directory")
	}
	return n, nil
}
func (r *mapRouter) Invalidate() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.invalidated++
}
func (r *mapRouter) Partitions(context.Context) ([]uint32, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.parts), nil
}
func (r *mapRouter) place(pid uint32, node uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.serve[pid] = node
	if !slices.Contains(r.parts, pid) {
		r.parts = append(r.parts, pid)
		slices.Sort(r.parts)
	}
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
}

func newMergeRig(t *testing.T) *mergeRig {
	t.Helper()
	r := &mergeRig{
		selfHub: deltas.NewHub(0), selfHosts: newHostSet(1),
		peerHub: deltas.NewHub(0), peerHosts: newHostSet(2),
		router: &mapRouter{serve: map[uint32]uint64{1: 1, 2: 2}, parts: []uint32{1, 2}},
	}
	peerSvc := newService(r.peerHosts, r.router, Options{Self: 2},
		func(b *Binding) { b.Deltas = fakeDeltas{hub: r.peerHub} })
	r.peer = &probe{SamplingClient: startService(t, peerSvc)}
	r.svc = newService(r.selfHosts, r.router, Options{Self: 1}, func(b *Binding) {
		b.Deltas = fakeDeltas{hub: r.selfHub}
		b.Peer = func(node uint64) (rpc.SamplingClient, error) {
			if node == 2 {
				return r.peer, nil
			}
			return nil, status.Errorf(codes.Unavailable, "no node %d", node)
		}
	})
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
	r.router.place(3, 2)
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
		return sendWithin(ctx, 100*time.Millisecond, func() error {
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
	svc := newService(hosts, &mapRouter{serve: map[uint32]uint64{}}, Options{Self: 2},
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

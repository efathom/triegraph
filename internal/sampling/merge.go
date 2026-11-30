package sampling

import (
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// The merged stream's timings (design §5.2-5.3).
const (
	// mergeBackoffMin and mergeBackoffMax bound the wait before a broken or
	// refused source is reopened: quick enough that a blip costs the
	// watermark a fraction of a second, slow enough that a node that is
	// down is not hammered by every subscriber.
	mergeBackoffMin = 100 * time.Millisecond
	mergeBackoffMax = 5 * time.Second
	// mergeDirectoryEvery is the directory re-read: the directory cache's
	// own TTL, so a re-read sooner would mostly see the same cache.
	mergeDirectoryEvery = pd.DefaultDirectoryTTL
	// mergeWatermarkEvery is the idle watermark: a trainer whose stream is
	// quiet still hears, once a second, that it has missed nothing.
	mergeWatermarkEvery = time.Second
	// mergeNewPartitionGrace is how long a partition the directory shows
	// must stay uncovered before it is opened from since_ts; a directory
	// read is scheduled for when it expires. A split child usually reaches
	// the directory after the parent's stream reports the split (PD learns
	// it from a heartbeat), but not always: opened from the directory
	// first, the child would resync -- a full re-read of its range --
	// instead of starting at the split, which costs nothing.
	mergeNewPartitionGrace = time.Second
	// mergeStickyFailures is how many failures in a row, other than a
	// refusal, a partition's node may have before the partition is
	// re-routed: a node that is merely slow to come back keeps its
	// partitions (and their rings) rather than sending them to a replica
	// whose ring may have been born later.
	mergeStickyFailures = 3
	// mergeSoloFor is how long a partition split onto a stream of its own
	// (after a shared stream was refused) must deliver cleanly before it
	// may share a stream again at its next reopen.
	mergeSoloFor = 10 * time.Second
	// mergeCallTimeout bounds one directory call, so a stuck PD cannot
	// stall routing.
	mergeCallTimeout = 2 * time.Second
	// mergeRouteParallel bounds the directory lookups in flight at once.
	mergeRouteParallel = 8
	// mergeQueue is how many deltas the sources may have read ahead of the
	// subscriber; past it they block, which is the backpressure.
	mergeQueue = 64
)

// mergeTimings are the merged stream's directory timings, on the Service so
// a test with an uncached directory can shrink them.
type mergeTimings struct {
	dirEvery time.Duration // the periodic directory re-read
	// dirTTL is the directory cache's TTL: a read that began this long
	// after the subscription cannot predate anything PD knew when it began.
	dirTTL time.Duration
	grace  time.Duration // mergeNewPartitionGrace
	// soloFor is mergeSoloFor.
	soloFor time.Duration
}

var defaultMergeTimings = mergeTimings{dirEvery: mergeDirectoryEvery, dirTTL: pd.DefaultDirectoryTTL, grace: mergeNewPartitionGrace, soloFor: mergeSoloFor}

// mergePart is the merger's state for one followed partition.
type mergePart struct {
	id uint32
	// cursor is the closed_ts delivered: everything at or before it has
	// gone to the subscriber. A source is (re)opened from here.
	cursor uint64
	// held is the partition's contribution to the watermark: cursor,
	// except just after a resync, which holds it at the snapshot the
	// subscriber re-reads from.
	held    uint64
	src     *mergeSource // nil while waiting to be opened
	due     time.Time    // when to open, while src is nil
	routing bool         // a route lookup for it is in flight
	fails   int          // consecutive failures, for the backoff

	// Routing is sticky: node is where its last source ran, and it is
	// opened there again while that node neither refuses it nor fails
	// mergeStickyFailures times in a row.
	node    uint64
	unavail int
	avoid   map[uint64]bool // nodes that refused it since it last delivered
	solo    bool            // opened on a stream of its own
	soloAt  time.Time       // when it went solo
	lastAt  time.Time       // its last delivery

	// merged: its own stream delivered MERGED_INTO at mergedAt, into
	// acceptor. Nothing later can arrive; it retires once the acceptor has
	// delivered past mergedAt. mergeKnown without merged: the acceptor
	// (MERGED_FROM, at mergedAt) or the directory (mergedAt 0) said so
	// first, and the donor's tail is still to be read.
	merged     bool
	mergeKnown bool
	mergedAt   uint64
	acceptor   uint32
	knownAt    time.Time // when the merge became known
	// knownCursor is the acceptor's cursor when the merge became known.
	knownCursor uint64

	explicit bool        // named in partition_ids
	rng      kv.VIDRange // the range the directory last listed it with
	hasRange bool
}

// mergeSource is one stream feeding the merger: this node's own rings, or
// one peer's SubscribeDeltas{local}, for a set of partitions sharing a
// cursor.
type mergeSource struct {
	node   uint64
	pids   []uint32
	cancel context.CancelFunc
	done   bool
}

type mergeMsg struct {
	src *mergeSource
	d   *rpc.GraphDelta
	err error // the source ended; d is nil
}

// routeAsk is what a route lookup needs to know about a partition, copied
// out of the loop's state.
type routeAsk struct {
	pid      uint32
	sticky   uint64 // 0: none, or not to be trusted any more
	avoid    map[uint64]bool
	acceptor uint32 // set for a donor whose acceptor is known
}

type routeRes struct {
	pid  uint32
	node uint64
	err  error
	// exhausted: every place the partition could be read from refused it
	// or is unknown to the directory.
	exhausted bool
}

type dirRead struct {
	infos   []PartitionInfo // nil: the read failed
	started time.Time
}

type merger struct {
	s    *Service
	b    Binding
	req  *rpc.DeltaSubscription
	send func(*rpc.GraphDelta) error
	ctx  context.Context
	wg   *sync.WaitGroup
	msgs chan mergeMsg
	t    mergeTimings

	all     bool // no partition_ids: follow the directory
	start   time.Time
	parts   map[uint32]*mergePart
	retired map[uint32]bool
	// uncovered is when the directory first showed each partition that no
	// source covers; such a partition counts toward the watermark at
	// since_ts, where it will be opened.
	uncovered map[uint32]time.Time
	listed    map[uint32]bool // ever seen in the directory
	lastInfos []PartitionInfo // the last directory read's listing
	// confirmed: a directory read that began a cache TTL after the
	// subscription has come back. Before it, the set of partitions may
	// lack one PD had only just adopted, so the watermark stays at
	// since_ts.
	confirmed bool

	dirResults chan dirRead
	dirBusy    bool
	dirAgain   bool      // another read is wanted once the one in flight is back
	extraRead  time.Time // an extra directory read is due then (zero: none)

	routed      chan []routeRes
	routingBusy bool

	sentW    uint64
	lastSent time.Time
}

// mergedDeltas is the cluster-wide stream: one source per subscribed
// partition (the local ring if this node hosts it, else the serving peer's
// own stream), each partition's deltas forwarded in that partition's
// order, split children and merge acceptors followed as their events
// arrive, and a watermark -- the least closed_ts any followed partition has
// delivered -- sent whenever it rises and every second while idle.
//
// Delivery is at least once after the watermark: a source that breaks is
// reopened at the partition's cursor, so the subscriber may see a change
// with ts above the cursor twice, never miss one. A partition whose source
// is down holds the watermark where it is.
//
// One goroutine (this one) owns every piece of state; sources only read
// and hand messages over, so a slow subscriber backs up into the bounded
// queue and stops them, and dropping it (send failing) cancels every
// source before this returns. Directory reads and route lookups run off
// this goroutine and hand their answers back the same way.
func (s *Service) mergedDeltas(ctx context.Context, b Binding, req *rpc.DeltaSubscription, send func(*rpc.GraphDelta) error) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	m := &merger{
		s: s, b: b, req: req, send: send, ctx: ctx, wg: &wg, t: s.merge,
		msgs:       make(chan mergeMsg, mergeQueue),
		all:        len(req.GetPartitionIds()) == 0,
		start:      time.Now(),
		parts:      map[uint32]*mergePart{},
		retired:    map[uint32]bool{},
		uncovered:  map[uint32]time.Time{},
		listed:     map[uint32]bool{},
		dirResults: make(chan dirRead, 1),
		routed:     make(chan []routeRes, 1),
		sentW:      req.GetSinceTs(),
		lastSent:   time.Now(),
	}
	dctx, dcancel := context.WithTimeout(ctx, mergeCallTimeout)
	infos, err := b.Router.Partitions(dctx)
	dcancel()
	if err != nil {
		return status.Errorf(codes.Unavailable, "sampling: list the cluster's partitions: %v", err)
	}
	if m.all {
		for _, in := range infos {
			m.add(in.ID, req.GetSinceTs())
		}
	} else {
		for _, pid := range req.GetPartitionIds() {
			if m.parts[pid] == nil {
				m.add(pid, req.GetSinceTs())
				m.parts[pid].explicit = true
			}
		}
	}
	if err := m.applyDirectory(dirRead{infos: infos, started: m.start}); err != nil {
		return err
	}
	// The read that can confirm the set: one that begins a TTL from now.
	m.wantRead(m.start.Add(m.t.dirTTL))
	dirTick := time.NewTicker(m.t.dirEvery)
	defer dirTick.Stop()
	wmTick := time.NewTicker(mergeWatermarkEvery)
	defer wmTick.Stop()
	wake := time.NewTimer(0)
	defer wake.Stop()
	for {
		next := m.openDue()
		if !m.extraRead.IsZero() && m.extraRead.Before(next) {
			next = m.extraRead
		}
		wake.Reset(time.Until(next))
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case msg := <-m.msgs:
			if err := m.handle(msg); err != nil {
				return err
			}
		case res := <-m.routed:
			if err := m.handleRouted(res); err != nil {
				return err
			}
		case <-wake.C:
		case <-dirTick.C:
			m.readDirectory()
		case r := <-m.dirResults:
			m.dirBusy = false
			if err := m.applyDirectory(r); err != nil {
				return err
			}
			if m.dirAgain {
				m.readDirectory()
			}
		case <-wmTick.C:
			if time.Since(m.lastSent) >= mergeWatermarkEvery && m.sentW > 0 {
				if err := m.emit(&rpc.GraphDelta{Watermark: m.sentW}); err != nil {
					return err
				}
			}
		}
		if !m.extraRead.IsZero() && !time.Now().Before(m.extraRead) {
			m.extraRead = time.Time{}
			m.readDirectory()
		}
		if err := m.advanceWatermark(); err != nil {
			return err
		}
	}
}

// add starts following pid from cursor, opened at the next openDue.
func (m *merger) add(pid uint32, cursor uint64) {
	m.parts[pid] = &mergePart{id: pid, cursor: cursor, held: cursor, due: time.Now()}
	delete(m.uncovered, pid)
}

func (m *merger) emit(d *rpc.GraphDelta) error {
	m.lastSent = time.Now()
	return m.send(d)
}

// wantRead asks for a directory read at t (the earliest asked wins).
func (m *merger) wantRead(t time.Time) {
	if m.extraRead.IsZero() || t.Before(m.extraRead) {
		m.extraRead = t
	}
}

// openDue hands every partition due a source to one batch of route
// lookups, and returns when the next waiting partition is due (far off
// when none is). A batch already in flight makes the rest wait for it: its
// answer comes back through m.routed and the loop calls this again.
func (m *merger) openDue() time.Time {
	now := time.Now()
	next := now.Add(time.Hour)
	if m.routingBusy {
		return next
	}
	var asks []routeAsk
	for pid, p := range m.parts {
		if p.src != nil || p.merged || p.routing {
			continue
		}
		if p.due.After(now) {
			next = minTime(next, p.due)
			continue
		}
		a := routeAsk{pid: pid, avoid: maps.Clone(p.avoid)}
		if p.unavail < mergeStickyFailures {
			a.sticky = p.node
		}
		if p.mergeKnown {
			a.acceptor = p.acceptor
		}
		p.routing = true
		asks = append(asks, a)
	}
	if len(asks) == 0 {
		return next
	}
	m.routingBusy = true
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		res := make([]routeRes, len(asks))
		sem := make(chan struct{}, mergeRouteParallel)
		var wg sync.WaitGroup
		for i, a := range asks {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				node, exhausted, err := m.route(a)
				res[i] = routeRes{pid: a.pid, node: node, err: err, exhausted: exhausted}
			}()
		}
		wg.Wait()
		select {
		case m.routed <- res:
		case <-m.ctx.Done():
		}
	}()
	return next
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// route is the node to stream a partition from, in order of preference:
//
//  1. the node it last streamed from (sticky: its ring is the one the
//     cursor came from, and a neighbour's departure is no reason to move);
//  2. this node, when it hosts the partition (no network);
//  3. for a donor whose acceptor is known, where the acceptor is served:
//     an acceptor replica keeps the donor's group and ring for its
//     retention window, so the donor's tail is still there;
//  4. this node, when it still has the partition's ring (a partition that
//     left, or a retained donor);
//  5. where the directory serves it.
//
// A node that refused the partition since it last delivered is skipped.
// exhausted reports that nowhere is left. Runs off the merge loop: it may
// wait on the directory.
func (m *merger) route(a routeAsk) (node uint64, exhausted bool, err error) {
	self := m.s.opts.Self
	ok := func(n uint64) bool { return n != 0 && !a.avoid[n] }
	hasRing := func() bool { return slices.Contains(m.b.Deltas.Partitions(), a.pid) }
	if ok(a.sticky) {
		return a.sticky, false, nil
	}
	if ok(self) && m.b.Local.Hosts(a.pid) {
		return self, false, nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, mergeCallTimeout)
	defer cancel()
	if a.acceptor != 0 {
		if n, err := m.b.Router.Serve(ctx, a.acceptor); err == nil && ok(n) && (n != self || hasRing()) {
			return m.peerOK(n)
		}
	}
	if ok(self) && hasRing() {
		return self, false, nil
	}
	n, err := m.b.Router.Serve(ctx, a.pid)
	if err != nil {
		// Only the directory's answer that it has no such partition
		// rules the last place out; a directory that could not be read
		// is retried.
		return 0, errors.Is(err, ErrUnknownPartition), err
	}
	if !ok(n) || (n == self && !hasRing()) {
		return 0, true, status.Errorf(codes.NotFound,
			"sampling: partition %d: every node it could be read from refused it", a.pid)
	}
	return m.peerOK(n)
}

func (m *merger) peerOK(n uint64) (uint64, bool, error) {
	if n != m.s.opts.Self && m.b.Peer == nil {
		return 0, false, status.Errorf(codes.Unavailable, "sampling: node %d is a peer and this node has no peers", n)
	}
	return n, false, nil
}

// handleRouted opens sources for a batch of route answers, grouped so each
// node gets one stream per cursor. Partitions sharing a stream must share
// a cursor: a stream opened at the lowest of several would report a
// resync for a partition whose own cursor its ring still covers. A solo
// partition (one whose shared stream was refused) gets a stream of its
// own, so a refusal names it.
func (m *merger) handleRouted(res []routeRes) error {
	m.routingBusy = false
	type key struct {
		node   uint64
		cursor uint64
		solo   uint32
	}
	groups := map[key][]uint32{}
	for _, r := range res {
		p := m.parts[r.pid]
		if p == nil {
			continue
		}
		p.routing = false
		if p.src != nil || p.merged {
			continue
		}
		if r.err != nil {
			if r.exhausted {
				if ts, ok := m.loseTS(p); ok {
					if err := m.lose(r.pid, p, ts); err != nil {
						return err
					}
					continue
				}
				// Start over: a node that refused may have it by now.
				p.avoid = nil
			}
			m.backoff(r.pid, p, r.err)
			continue
		}
		k := key{node: r.node, cursor: p.cursor}
		if p.solo {
			k.solo = r.pid
		}
		groups[k] = append(groups[k], r.pid)
	}
	for k, pids := range groups {
		slices.Sort(pids)
		m.open(k.node, k.cursor, pids)
	}
	return nil
}

// loseTS is the snapshot_ts for the resync that replaces a merged-away
// donor's unreadable tail: the merge's ts when the acceptor reported it.
// When the merge was seen only in the directory, it is a closed_ts the
// acceptor delivered past the one it had delivered when the directory
// showed the merge -- a promise made after the merge was known, not a
// replica's stale one. Either way the subscriber refreshes the range's
// current owner and re-reads the range at that refreshed snapshot (the
// resync field's contract), so snapshot_ts is a floor, not where to read.
//
// An acceptor no longer followed (merged on itself, and retired) hands the
// donor to whichever listed partition now covers its range, followed from
// here; with none listed, the answer is 0 at once: re-read from a refresh.
// ok is false while the answer waits on the acceptor's next promise.
func (m *merger) loseTS(p *mergePart) (uint64, bool) {
	if !p.mergeKnown {
		return 0, false
	}
	if p.mergedAt > 0 {
		return p.mergedAt, true
	}
	a := m.parts[p.acceptor]
	if a == nil {
		if !p.hasRange {
			return 0, true
		}
		for _, in := range m.lastInfos {
			if in.ID == p.id || m.retired[in.ID] || !covers(in.Range, p.rng) {
				continue
			}
			if m.parts[in.ID] == nil {
				m.add(in.ID, m.req.GetSinceTs())
				m.parts[in.ID].rng, m.parts[in.ID].hasRange = in.Range, true
			}
			m.knowMerge(p, in.ID)
			return 0, false
		}
		return 0, true
	}
	if a.cursor > p.knownCursor {
		return a.cursor, true
	}
	return 0, false
}

// knowMerge records that p was merged into acceptor, and what the
// acceptor had promised at that moment.
func (m *merger) knowMerge(p *mergePart, acceptor uint32) {
	p.mergeKnown, p.acceptor, p.knownAt = true, acceptor, time.Now()
	if a := m.parts[acceptor]; a != nil {
		p.knownCursor = a.cursor
	}
}

// lose gives up on reading a merged-away donor's tail -- no node holds its
// ring any more, or the ring that does has lapped -- and tells the
// subscriber to re-read the donor's former range instead, from a snapshot
// refreshed for the range's current owner (snapshot_ts is ts, a floor; see
// loseTS): every change to those rows after the merge arrives on the
// acceptor's stream. The donor then retires; the acceptor, which is
// followed, holds the watermark.
func (m *merger) lose(pid uint32, p *mergePart, ts uint64) error {
	rg := &rpc.VidRange{}
	if p.hasRange {
		hi := p.rng.Hi
		if hi == ^uint64(0) {
			hi = 0 // the wire's "unbounded"
		}
		rg = &rpc.VidRange{Lo: p.rng.Lo, Hi: hi}
	}
	log.Printf("sampling: merged deltas: partition %d merged into %d and its tail after %d is unreadable; "+
		"telling the subscriber to re-read [%d,%d) from %d", pid, p.acceptor, p.cursor, rg.GetLo(), rg.GetHi(), ts)
	if err := m.emit(&rpc.GraphDelta{
		Ts: ts, PartitionId: pid, Resync: true, SnapshotTs: ts, ClosedTs: ts, Range: rg,
	}); err != nil {
		return err
	}
	m.retire(pid)
	return nil
}

func (m *merger) backoff(pid uint32, p *mergePart, err error) {
	p.fails++
	d := mergeBackoffMin << min(p.fails-1, 10)
	d = min(d, mergeBackoffMax)
	p.due = time.Now().Add(d)
	if p.fails == 1 || d == mergeBackoffMax {
		log.Printf("sampling: merged deltas: partition %d: %v; retrying in %s", pid, err, d)
	}
}

// open starts one source for pids on node from cursor.
func (m *merger) open(node uint64, cursor uint64, pids []uint32) {
	ctx, cancel := context.WithCancel(m.ctx)
	src := &mergeSource{node: node, pids: pids, cancel: cancel}
	for _, pid := range pids {
		p := m.parts[pid]
		p.src = src
		if p.node != node {
			p.node, p.unavail = node, 0
		}
	}
	sub := &rpc.DeltaSubscription{
		SinceTs: cursor, PartitionIds: pids, FeatureGroups: m.req.GetFeatureGroups(), Local: true,
	}
	push := func(d *rpc.GraphDelta) error {
		select {
		case m.msgs <- mergeMsg{src: src, d: d}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		var err error
		if node == m.s.opts.Self {
			err = m.s.nodeDeltas(ctx, m.b, sub, push)
		} else {
			err = m.peerStream(ctx, node, sub, push)
		}
		if err == nil {
			err = status.Error(codes.Unavailable, "sampling: delta source ended")
		}
		select {
		case m.msgs <- mergeMsg{src: src, err: err}:
		case <-ctx.Done():
		}
	}()
}

func (m *merger) peerStream(ctx context.Context, node uint64, sub *rpc.DeltaSubscription, push func(*rpc.GraphDelta) error) error {
	cl, err := m.b.Peer(node)
	if err != nil {
		return status.Errorf(codes.Unavailable, "sampling: peer %d: %v", node, err)
	}
	st, err := cl.SubscribeDeltas(ctx, sub)
	if err != nil {
		return err
	}
	for {
		d, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := push(d); err != nil {
			return err
		}
	}
}

// handle takes one message from a source.
func (m *merger) handle(msg mergeMsg) error {
	src := msg.src
	if src.done {
		return nil // cancelled: its partitions moved on
	}
	if msg.err != nil {
		m.broken(src, msg.err)
		return nil
	}
	d := msg.d
	pid := d.GetPartitionId()
	p := m.parts[pid]
	if p == nil || p.src != src {
		return nil
	}
	p.fails, p.unavail, p.avoid = 0, 0, nil
	p.lastAt = time.Now()
	if p.solo && p.lastAt.Sub(p.soloAt) >= m.t.soloFor {
		p.solo = false // served cleanly: it may share a stream at its next reopen
	}
	if ts, ok := m.loseTS(p); ok && d.GetResync() && !p.merged {
		// The donor's retained ring lapped (or was reset) before its tail
		// was read: what it would re-read is the donor's range, now on the
		// acceptor, which lose names.
		src.done = true
		src.cancel()
		m.requeue(src, pid)
		return m.lose(pid, p, ts)
	}
	content := d.GetResync() || d.GetTopology() != nil ||
		len(d.GetInserted())+len(d.GetDeleted())+len(d.GetFeatures()) > 0
	// A delta at or before the cursor was delivered before the source
	// last broke; the cursor only moves on closed_ts, so the first chunk
	// of a timestamp cut across messages is never one of them.
	fresh := d.GetTs() > p.cursor
	if content && (fresh || d.GetResync()) {
		if err := m.emit(d); err != nil {
			return err
		}
	}
	if tp := d.GetTopology(); tp != nil && fresh {
		m.follow(pid, p, d.GetTs(), tp)
	}
	p.cursor = max(p.cursor, d.GetClosedTs())
	p.held = p.cursor
	if d.GetResync() {
		// What the subscriber has of the partition is the re-read at
		// snapshot_ts. (A subscriber that disconnects before finishing the
		// re-read resumes from min(watermark, snapshot_ts): see the
		// resync field's contract.)
		p.held = min(p.cursor, d.GetSnapshotTs())
	}
	m.retireMerged()
	return nil
}

// broken handles a source that ended. A refusal (NOT_FOUND, OUT_OF_RANGE)
// of a stream shared by several partitions does not say which one left,
// so each is reopened alone on the same node, where the one that left is
// refused again by name; a refusal of a solo stream rules that node out
// for its partition. Anything else is the node failing, retried there
// with backoff until mergeStickyFailures.
func (m *merger) broken(src *mergeSource, err error) {
	src.done = true
	src.cancel()
	code := status.Code(err)
	refused := code == codes.NotFound || code == codes.OutOfRange
	if refused {
		m.b.Router.Invalidate()
	}
	var live []uint32
	for _, pid := range src.pids {
		if p := m.parts[pid]; p != nil && p.src == src {
			live = append(live, pid)
		}
	}
	for _, pid := range live {
		p := m.parts[pid]
		p.src = nil
		if p.merged {
			continue // its tail is read: nothing more will come
		}
		switch {
		case refused && len(live) > 1:
			p.solo, p.soloAt = true, time.Now()
			p.due = time.Now()
		case refused:
			if p.avoid == nil {
				p.avoid = map[uint64]bool{}
			}
			p.avoid[src.node] = true
			p.due = time.Now()
		default:
			p.unavail++
			m.backoff(pid, p, err)
		}
	}
}

// requeue puts the partitions of a cancelled source, other than except,
// back to be opened on the same node.
func (m *merger) requeue(src *mergeSource, except uint32) {
	for _, pid := range src.pids {
		if p := m.parts[pid]; pid != except && p != nil && p.src == src {
			p.src, p.due = nil, time.Now()
		}
	}
}

// follow acts on a topology event: a split's child is followed from the
// split itself, which the subscriber has seen every row of under the
// parent; a merge's acceptor is followed (from since_ts, if it was not
// subscribed: its own rows are new to the subscriber) and the donor ends
// once its tail is read. The acceptor's side of a merge also says where a
// donor whose source is down can still be read.
func (m *merger) follow(pid uint32, p *mergePart, ts uint64, tp *rpc.TopologyEvent) {
	other := tp.GetOther()
	switch tp.GetKind() {
	case rpc.TopologyEvent_SPLIT:
		if m.parts[other] == nil && !m.retired[other] {
			m.add(other, ts)
		}
	case rpc.TopologyEvent_MERGED_INTO:
		p.merged, p.mergeKnown, p.mergedAt, p.acceptor, p.knownAt = true, true, ts, other, time.Now()
		if m.parts[other] == nil && !m.retired[other] {
			m.add(other, m.req.GetSinceTs())
		}
	case rpc.TopologyEvent_MERGED_FROM:
		dp := m.parts[other]
		if dp == nil && m.all && !m.retired[other] && ts > m.req.GetSinceTs() {
			// The donor left the directory before this subscription read
			// it, so only the acceptor says its changes in (since_ts, ts]
			// are owed: follow it from since_ts, and read its tail from
			// the retained ring or, with none, have it re-read. Its own
			// range was never listed; the acceptor's, which now holds it,
			// bounds the re-read (a superset, never the whole keyspace).
			m.add(other, m.req.GetSinceTs())
			dp = m.parts[other]
			dp.rng, dp.hasRange = p.rng, p.hasRange
		}
		if dp != nil && !dp.merged {
			m.knowMerge(dp, pid)
			dp.mergedAt = ts
			if dp.src == nil {
				// Its own node is not answering: go to the acceptor's
				// replicas now, rather than after the backoff.
				dp.unavail = mergeStickyFailures
				dp.due = time.Now()
			}
		}
	}
	m.readDirectory()
}

// retireMerged drops every donor whose tail is read and whose acceptor has
// delivered past the merge: from there the donor's rows' changes arrive on
// the acceptor, and the donor, which will never deliver again, must stop
// holding the watermark.
func (m *merger) retireMerged() {
	for pid, p := range m.parts {
		if !p.merged {
			continue
		}
		if a := m.parts[p.acceptor]; a != nil && a.held < p.mergedAt {
			continue
		}
		m.retire(pid)
	}
}

func (m *merger) retire(pid uint32) {
	p := m.parts[pid]
	delete(m.parts, pid)
	m.retired[pid] = true
	if src := p.src; src != nil && !src.done {
		if !slices.ContainsFunc(src.pids, func(q uint32) bool { return m.parts[q] != nil && m.parts[q].src == src }) {
			src.done = true
			src.cancel()
		}
	}
}

// readDirectory starts a directory read, or, with one in flight, asks for
// another once it is back -- so a read wanted now always begins now or
// later, never earlier.
func (m *merger) readDirectory() {
	if m.dirBusy {
		m.dirAgain = true
		return
	}
	m.dirBusy, m.dirAgain = true, false
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		started := time.Now()
		ctx, cancel := context.WithTimeout(m.ctx, mergeCallTimeout)
		defer cancel()
		infos, err := m.b.Router.Partitions(ctx)
		if err != nil {
			log.Printf("sampling: merged deltas: read the directory: %v", err)
			infos = nil
		} else if infos == nil {
			infos = []PartitionInfo{}
		}
		select {
		case m.dirResults <- dirRead{infos: infos, started: started}:
		case <-m.ctx.Done():
		}
	}()
}

// applyDirectory reconciles the followed set with a directory read:
//
//   - every followed partition's range is recorded, for the resync that
//     names a merged-away donor's vids;
//   - with no partition_ids, a partition no source covers is opened from
//     since_ts once it has stayed uncovered for the grace;
//   - a followed partition the directory has dropped, whose range a listed
//     one now covers, was merged into it: that acceptor is followed, and
//     the donor's tail read from wherever its ring survives;
//   - an explicitly named partition no read has ever listed ends the
//     stream NOT_FOUND once a confirming read (one begun a cache TTL after
//     the subscription) still does not list it.
//
// infos nil is a failed read: nothing is concluded.
func (m *merger) applyDirectory(r dirRead) error {
	if r.infos == nil {
		return nil
	}
	now := time.Now()
	m.lastInfos = r.infos
	byID := map[uint32]PartitionInfo{}
	for _, in := range r.infos {
		byID[in.ID] = in
		m.listed[in.ID] = true
		if p := m.parts[in.ID]; p != nil {
			p.rng, p.hasRange = in.Range, true
			continue
		}
		if !m.all || m.retired[in.ID] {
			continue
		}
		first, seen := m.uncovered[in.ID]
		if !seen {
			m.uncovered[in.ID] = now
			m.wantRead(now.Add(m.t.grace))
			continue
		}
		if now.Sub(first) >= m.t.grace {
			m.add(in.ID, m.req.GetSinceTs())
			m.parts[in.ID].rng, m.parts[in.ID].hasRange = in.Range, true
		}
	}
	for pid := range m.uncovered {
		if _, ok := byID[pid]; !ok {
			delete(m.uncovered, pid)
		}
	}
	for pid, p := range m.parts {
		if _, ok := byID[pid]; ok || p.mergeKnown || !p.hasRange {
			continue
		}
		for _, in := range r.infos {
			if in.ID != pid && covers(in.Range, p.rng) {
				if m.parts[in.ID] == nil && !m.retired[in.ID] {
					m.add(in.ID, m.req.GetSinceTs())
					m.parts[in.ID].rng, m.parts[in.ID].hasRange = in.Range, true
				}
				m.knowMerge(p, in.ID)
				break
			}
		}
	}
	if r.started.Sub(m.start) >= m.t.dirTTL {
		m.confirmed = true
		for pid, p := range m.parts {
			if p.explicit && !m.listed[pid] {
				return status.Errorf(codes.NotFound, "sampling: partition %d is not in the cluster's directory", pid)
			}
		}
	}
	return nil
}

// covers reports whether outer holds all of inner.
func covers(outer, inner kv.VIDRange) bool {
	return outer.Lo <= inner.Lo && inner.Hi <= outer.Hi
}

// advanceWatermark sends the watermark when it rises: the least
// contribution over every followed partition -- one waiting for a source
// included -- and every partition the directory lists that is not yet
// followed, at since_ts, where it will be opened. With no partition_ids it
// does not pass since_ts until a directory read has confirmed the set. It
// never goes down: a partition added later holds it where it is rather
// than unsaying what was said.
func (m *merger) advanceWatermark() error {
	if len(m.parts) == 0 || (m.all && !m.confirmed) {
		return nil
	}
	w := ^uint64(0)
	for _, p := range m.parts {
		w = min(w, p.held)
	}
	if len(m.uncovered) > 0 {
		w = min(w, m.req.GetSinceTs())
	}
	if w <= m.sentW {
		return nil
	}
	m.sentW = w
	return m.emit(&rpc.GraphDelta{Watermark: w})
}

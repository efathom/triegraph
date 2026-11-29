package sampling

import (
	"context"
	"errors"
	"io"
	"log"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	mergeDirectoryEvery = 5 * time.Second
	// mergeWatermarkEvery is the idle watermark: a trainer whose stream is
	// quiet still hears, once a second, that it has missed nothing.
	mergeWatermarkEvery = time.Second
	// mergeNewPartitionGrace is how long a partition the directory shows
	// must stay uncovered before it is opened from since_ts. A split child
	// usually reaches the directory after the parent's stream reports the
	// split (PD learns it from a heartbeat), but not always: opened from
	// the directory first, the child would resync -- a full re-read of its
	// range -- instead of starting at the split, which costs nothing.
	mergeNewPartitionGrace = time.Second
	// mergeGoneReads is how many directory reads in a row a partition that
	// was listed and has no source must be missing from before the merger
	// stops waiting for it.
	mergeGoneReads = 3
	// mergeCallTimeout bounds one directory call, so a stuck PD cannot
	// stall the stream it serves.
	mergeCallTimeout = 2 * time.Second
	// mergeQueue is how many deltas the sources may have read ahead of the
	// subscriber; past it they block, which is the backpressure.
	mergeQueue = 64
)

// mergePart is the merger's state for one subscribed partition.
type mergePart struct {
	// cursor is the closed_ts delivered: everything at or before it has
	// gone to the subscriber. A source is (re)opened from here.
	cursor uint64
	// held is the partition's contribution to the watermark: cursor,
	// except just after a resync, which holds it at the snapshot the
	// subscriber re-reads from.
	held  uint64
	src   *mergeSource // nil while waiting to be opened
	due   time.Time    // when to open, while src is nil
	fails int          // consecutive failures, for the backoff
	// merged: a MERGED_INTO was seen at mergedAt, into acceptor. Nothing
	// later can arrive on this partition; it retires once the acceptor
	// has delivered past mergedAt.
	merged   bool
	mergedAt uint64
	acceptor uint32
	listed   bool // seen in the directory
	absent   int  // directory reads in a row it was missing from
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

type merger struct {
	s    *Service
	b    Binding
	req  *rpc.DeltaSubscription
	send func(*rpc.GraphDelta) error
	ctx  context.Context
	wg   *sync.WaitGroup
	msgs chan mergeMsg

	all     bool // no partition_ids: follow the directory
	parts   map[uint32]*mergePart
	retired map[uint32]bool
	// uncovered is when the directory first showed each partition that no
	// source covers.
	uncovered map[uint32]time.Time

	dirResults chan []uint32
	dirBusy    bool
	dirAgain   bool // a topology event arrived while a read was in flight

	sentW    uint64
	lastSent time.Time
}

// mergedDeltas is the cluster-wide stream: one source per subscribed
// partition (the local ring if this node hosts it, else the serving peer's
// own stream), each partition's deltas forwarded in that partition's
// order, split children and merge acceptors followed as their events
// arrive, and a watermark -- the least closed_ts any subscribed partition
// has delivered -- sent whenever it rises and every second while idle.
//
// Delivery is at least once after the watermark: a source that breaks is
// reopened at the partition's cursor, so the subscriber may see a change
// with ts above the cursor twice, never miss one. A partition whose source
// is down holds the watermark where it is.
//
// One goroutine (this one) owns every piece of state; sources only read
// and hand messages over, so a slow subscriber backs up into the bounded
// queue and stops them, and dropping it (send failing) cancels every
// source before this returns.
func (s *Service) mergedDeltas(ctx context.Context, b Binding, req *rpc.DeltaSubscription, send func(*rpc.GraphDelta) error) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	m := &merger{
		s: s, b: b, req: req, send: send, ctx: ctx, wg: &wg,
		msgs:       make(chan mergeMsg, mergeQueue),
		all:        len(req.GetPartitionIds()) == 0,
		parts:      map[uint32]*mergePart{},
		retired:    map[uint32]bool{},
		uncovered:  map[uint32]time.Time{},
		dirResults: make(chan []uint32, 1),
		sentW:      req.GetSinceTs(),
		lastSent:   time.Now(),
	}
	pids := req.GetPartitionIds()
	if m.all {
		dctx, dcancel := context.WithTimeout(ctx, mergeCallTimeout)
		var err error
		pids, err = b.Router.Partitions(dctx)
		dcancel()
		if err != nil {
			return status.Errorf(codes.Unavailable, "sampling: list the cluster's partitions: %v", err)
		}
	}
	for _, pid := range pids {
		if m.parts[pid] == nil {
			m.add(pid, req.GetSinceTs())
			m.parts[pid].listed = m.all
		}
	}
	dirTick := time.NewTicker(mergeDirectoryEvery)
	defer dirTick.Stop()
	wmTick := time.NewTicker(mergeWatermarkEvery)
	defer wmTick.Stop()
	openTimer := time.NewTimer(0)
	defer openTimer.Stop()
	for {
		next := m.openDue()
		openTimer.Reset(time.Until(next))
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case msg := <-m.msgs:
			if err := m.handle(msg); err != nil {
				return err
			}
		case <-openTimer.C:
		case <-dirTick.C:
			m.readDirectory()
		case ids := <-m.dirResults:
			m.applyDirectory(ids)
		case <-wmTick.C:
			if time.Since(m.lastSent) >= mergeWatermarkEvery && m.sentW > 0 {
				if err := m.emit(&rpc.GraphDelta{Watermark: m.sentW}); err != nil {
					return err
				}
			}
		}
		if err := m.advanceWatermark(); err != nil {
			return err
		}
	}
}

// add starts following pid from cursor, opened at the next openDue.
func (m *merger) add(pid uint32, cursor uint64) {
	m.parts[pid] = &mergePart{cursor: cursor, held: cursor, due: time.Now()}
	delete(m.uncovered, pid)
}

func (m *merger) emit(d *rpc.GraphDelta) error {
	m.lastSent = time.Now()
	return m.send(d)
}

// openDue opens a source for every partition due one, grouped so each
// node gets one stream per cursor, and returns when the next waiting
// partition is due (far off when none is). Partitions sharing a stream
// must share a cursor: a stream opened at the lowest of several would
// report a resync for a partition whose own cursor its ring still covers.
func (m *merger) openDue() time.Time {
	now := time.Now()
	next := now.Add(time.Hour)
	type key struct {
		node   uint64
		cursor uint64
	}
	groups := map[key][]uint32{}
	for pid, p := range m.parts {
		if p.src != nil || p.merged {
			continue
		}
		if p.due.After(now) {
			next = minTime(next, p.due)
			continue
		}
		node, err := m.route(pid)
		if err != nil {
			m.backoff(pid, p, err)
			next = minTime(next, p.due)
			continue
		}
		k := key{node, p.cursor}
		groups[k] = append(groups[k], pid)
	}
	for k, pids := range groups {
		slices.Sort(pids)
		m.open(k.node, k.cursor, pids)
	}
	return next
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// route is the node to stream pid from: this one when it hosts pid (its
// ring is as good as any replica's and costs no network), else the one
// the directory serves pid from.
func (m *merger) route(pid uint32) (uint64, error) {
	self := m.s.opts.Self
	if m.b.Local.Hosts(pid) {
		return self, nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, mergeCallTimeout)
	defer cancel()
	node, err := m.b.Router.Serve(ctx, pid)
	if err != nil {
		m.b.Router.Invalidate()
		return 0, err
	}
	if node == self || node == 0 {
		// The directory says here (or nowhere), but this node does not
		// host it: the directory is behind.
		m.b.Router.Invalidate()
		return 0, status.Errorf(codes.NotFound, "sampling: the directory serves partition %d from node %d, which does not host it", pid, node)
	}
	if m.b.Peer == nil {
		return 0, status.Errorf(codes.Unavailable, "sampling: partition %d is on node %d and this node has no peers", pid, node)
	}
	return node, nil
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
		m.parts[pid].src = src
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
		src.done = true
		src.cancel()
		code := status.Code(msg.err)
		if code == codes.NotFound || code == codes.OutOfRange {
			m.b.Router.Invalidate()
		}
		for _, pid := range src.pids {
			p := m.parts[pid]
			if p == nil || p.src != src {
				continue
			}
			p.src = nil
			if !p.merged {
				m.backoff(pid, p, msg.err)
			}
		}
		return nil
	}
	d := msg.d
	pid := d.GetPartitionId()
	p := m.parts[pid]
	if p == nil || p.src != src {
		return nil
	}
	p.fails = 0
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
		// The subscriber re-reads the partition at snapshot_ts: until
		// then, that is as far as it can be said to have the partition.
		p.held = min(p.cursor, d.GetSnapshotTs())
	}
	m.retireMerged()
	return nil
}

// follow acts on a topology event: a split's child is followed from the
// split itself, which the subscriber has seen every row of under the
// parent; a merge's acceptor is followed (from since_ts, if it was not
// subscribed: its own rows are new to the subscriber) and the donor ends.
func (m *merger) follow(pid uint32, p *mergePart, ts uint64, tp *rpc.TopologyEvent) {
	other := tp.GetOther()
	switch tp.GetKind() {
	case rpc.TopologyEvent_SPLIT:
		if m.parts[other] == nil && !m.retired[other] {
			m.add(other, ts)
		}
	case rpc.TopologyEvent_MERGED_INTO:
		p.merged, p.mergedAt, p.acceptor = true, ts, other
		if m.parts[other] == nil && !m.retired[other] {
			m.add(other, m.req.GetSinceTs())
		}
	}
	m.dirAgain = true
	m.readDirectory()
}

// retireMerged drops every donor whose acceptor has delivered past the
// merge: from there the donor's rows' changes arrive on the acceptor, and
// the donor, which will never deliver again, must stop holding the
// watermark.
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

// readDirectory starts a directory read, unless one is in flight (then a
// topology event asks for another after it).
func (m *merger) readDirectory() {
	if !m.all {
		return
	}
	if m.dirBusy {
		return
	}
	m.dirBusy, m.dirAgain = true, false
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ctx, cancel := context.WithTimeout(m.ctx, mergeCallTimeout)
		defer cancel()
		ids, err := m.b.Router.Partitions(ctx)
		if err != nil {
			log.Printf("sampling: merged deltas: read the directory: %v", err)
			ids = nil
		}
		select {
		case m.dirResults <- ids:
		case <-m.ctx.Done():
		}
	}()
}

// applyDirectory reconciles the subscribed set with a directory read: a
// partition no source covers is opened from since_ts once it has stayed
// uncovered for mergeNewPartitionGrace, and one that was listed, is now
// gone and has no source is let go after mergeGoneReads reads -- it was
// merged away while its source was down, and waiting for it would hold
// the watermark forever. nil is a failed read: nothing is concluded.
func (m *merger) applyDirectory(ids []uint32) {
	m.dirBusy = false
	if ids == nil {
		return
	}
	now := time.Now()
	for _, pid := range ids {
		if p := m.parts[pid]; p != nil {
			p.listed, p.absent = true, 0
			continue
		}
		if m.retired[pid] {
			continue
		}
		first, ok := m.uncovered[pid]
		if !ok {
			m.uncovered[pid] = now
			continue
		}
		if now.Sub(first) >= mergeNewPartitionGrace {
			m.add(pid, m.req.GetSinceTs())
			m.parts[pid].listed = true
		}
	}
	for pid := range m.uncovered {
		if !slices.Contains(ids, pid) {
			delete(m.uncovered, pid)
		}
	}
	for pid, p := range m.parts {
		if slices.Contains(ids, pid) || !p.listed || p.src != nil || p.merged {
			continue
		}
		if p.absent++; p.absent >= mergeGoneReads {
			log.Printf("sampling: merged deltas: partition %d left the directory while its source was down; "+
				"changes to it after %d that were not delivered before it went are not in this stream", pid, p.cursor)
			m.retire(pid)
		}
	}
	if m.dirAgain {
		m.readDirectory()
	}
}

// advanceWatermark sends the watermark when it rises: the least
// contribution over every followed partition, a partition waiting for a
// source included. It never goes down: a partition added later (a merge's
// acceptor followed from since_ts) holds it where it is rather than
// unsaying what was said.
func (m *merger) advanceWatermark() error {
	if len(m.parts) == 0 {
		return nil
	}
	w := ^uint64(0)
	for _, p := range m.parts {
		w = min(w, p.held)
	}
	if w <= m.sentW {
		return nil
	}
	m.sentW = w
	return m.emit(&rpc.GraphDelta{Watermark: w})
}

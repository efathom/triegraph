package rpc

import (
	"context"
	"log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/obs"
	"triegraph/internal/raftx"
)

// TransportOptions tunes the per-peer queues.
type TransportOptions struct {
	// QueueDepth is how many messages may be outstanding for one peer.
	// Bounded on purpose: an unbounded queue turns a slow peer into an
	// out-of-memory kill, which is strictly worse than dropping messages
	// raft will retransmit anyway.
	QueueDepth int
	// BatchMax is the most messages coalesced into one RaftBatch.
	BatchMax int
}

func (o TransportOptions) withDefaults() TransportOptions {
	if o.QueueDepth <= 0 {
		o.QueueDepth = 4096
	}
	if o.BatchMax <= 0 {
		o.BatchMax = 256
	}
	return o
}

// Transport is the node's shared outbound path: one queue and one stream per
// PEER, carrying messages from every group on the node.
type Transport struct {
	reg  *Registry
	opts TransportOptions

	queues map[uint64]chan *queued
	// groups are the adapters ForGroup handed out, so an ack naming a
	// group can reach that group's reporter.
	groupsMu sync.Mutex
	groups   map[uint64]*groupTransport
	stop   chan struct{}
	// ctx bounds every peer stream; cancelled by Close.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	drops  atomic.Uint64
	paused atomic.Bool

	closeOnce sync.Once
}

// NewTransport starts one sender goroutine per peer.
func NewTransport(reg *Registry, opts TransportOptions) *Transport {
	return newTransport(reg, opts, false)
}

// newTransport builds the transport with its send loops either running or
// parked from the outset.
//
// Starting them parked is not the same as pausing them afterwards. The loops
// are live the moment their goroutines start, and one that has already
// reached its blocking receive takes the next message queued no matter what
// a flag set later says — it is not looking at the flag, it is asleep on the
// channel. A test that means to inspect a queue therefore has to pause the
// loops BEFORE they can reach that receive, and here is the only point where
// that is still true.
func newTransport(reg *Registry, opts TransportOptions, paused bool) *Transport {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{
		reg:    reg,
		opts:   opts,
		queues: map[uint64]chan *queued{},
		groups: map[uint64]*groupTransport{},
		stop:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
	// Stored before a single loop starts, so the first thing each one does
	// is check this and park.
	t.paused.Store(paused)
	for _, id := range reg.IDs() {
		q := make(chan *queued, opts.QueueDepth)
		t.queues[id] = q
		t.wg.Add(1)
		go t.sendLoop(id, q)
	}
	return t
}

// ForGroup returns the raftx.Transport for one group.
//
// raftx.Transport is Send(msgs) with no group parameter — the group is known
// at wiring time, not per call — so the tag is attached here rather than by
// widening an interface that is already verified.
//
// It is a raftx.ReportingTransport: a message it fails to deliver is
// reported back to the group (see failed).
func (t *Transport) ForGroup(group uint64) raftx.Transport {
	g := &groupTransport{t: t, group: group}
	t.groupsMu.Lock()
	t.groups[group] = g
	t.groupsMu.Unlock()
	return g
}

type groupTransport struct {
	t     *Transport
	group uint64
	rep   atomic.Pointer[raftx.Reporter]
}

func (g *groupTransport) Send(msgs []*raftpb.Message) { g.t.send(g, msgs) }

// SetReporter implements raftx.ReportingTransport.
func (g *groupTransport) SetReporter(r raftx.Reporter) { g.rep.Store(&r) }

func (g *groupTransport) reporter() raftx.Reporter {
	if r := g.rep.Load(); r != nil {
		return *r
	}
	return nil
}

// queued is one message waiting for its peer's stream, with what a failed
// send must report.
type queued struct {
	gm   *GroupMessage
	snap bool // a MsgSnap: its loss is reported as a snapshot failure
	from *groupTransport
}

// failed reports undelivered messages to their groups, as etcd's own
// transport does. raft keeps a follower it sent a snapshot to in
// StateSnapshot, sending it nothing, until the snapshot is reported, so a
// snapshot lost here unreported leaves that follower behind for good. Any
// other message raft retransmits on its own; it is reported only when the
// peer itself is unreachable (unreachable), which moves a replicating
// follower back to probing. Reports are non-blocking (raftx queues them),
// which matters because send runs on the group's own loop goroutine.
func (t *Transport) failed(peer uint64, qs []*queued, unreachable bool) {
	told := map[*groupTransport]bool{}
	for _, q := range qs {
		r := q.from.reporter()
		if r == nil {
			continue
		}
		if unreachable && !told[q.from] {
			told[q.from] = true
			r.ReportUnreachable(peer)
		}
		if q.snap {
			r.ReportSnapshotFailure(peer)
		}
	}
}

// send enqueues messages, dropping any it cannot place immediately.
//
// This runs on the group's loop goroutine. It must not block: that goroutine
// also services Propose, Step and every Ready, so a Send that waits on a
// slow peer stops the whole partition.
func (t *Transport) send(from *groupTransport, msgs []*raftpb.Message) {
	for _, m := range msgs {
		to := m.GetTo()
		item := &queued{snap: m.GetType() == raftpb.MsgSnap, from: from}
		q, ok := t.queues[to]
		if !ok {
			// Either an unknown peer, or addressed to this node. The
			// latter cannot happen: etcd raft never emits self-directed
			// messages in Ready.Messages — self traffic is applied
			// in-process via stepsOnAdvance on Advance, and raft.send
			// panics on a self-addressed message rather than queueing
			// one. (Routing one back through Step here would also
			// deadlock: send runs on the group's loop goroutine, and
			// Step blocks waiting for that same goroutine.) So a
			// missing queue means "not in the topology", and the
			// message is dropped and counted for raft to retransmit.
			t.drop(to)
			t.failed(to, []*queued{item}, true)
			continue
		}
		b, err := proto.Marshal(m)
		if err != nil {
			t.drop(to)
			t.failed(to, []*queued{item}, false)
			continue
		}
		item.gm = &GroupMessage{Group: from.group, Msg: b}
		select {
		case q <- item:
		default:
			// Queue full. Safe: raft retransmits anything unacknowledged
			// (a snapshot once it is reported). Costly and invisible
			// without the metric, hence the counter.
			t.drop(to)
			t.failed(to, []*queued{item}, false)
		}
	}
}

func (t *Transport) drop(peer uint64) {
	t.dropN(peer, 1)
}

// dropN records n discarded messages for a peer in both the local counter
// and the exported metric. Every discard path must go through here: a drop
// counted locally but invisible in the metric is how a degraded cluster
// looks identical to a healthy one.
func (t *Transport) dropN(peer uint64, n uint64) {
	if n == 0 {
		return
	}
	t.drops.Add(n)
	for i := uint64(0); i < n; i++ {
		obs.RPCDropped.WithLabelValues(strconv.FormatUint(peer, 10)).Inc()
	}
}

// sent reports each snapshot in a batch the stream accepted as sent
// (SnapshotFinish), etcd rafthttp's model: from here raft probes the
// follower rather than waiting on it, so a snapshot lost after the write
// returned -- the peer died mid-transfer, the connection reset -- costs a
// rejected probe and a fresh snapshot, not a follower left behind.
func (t *Transport) sent(peer uint64, items []*queued) {
	for _, q := range items {
		if !q.snap {
			continue
		}
		if r := q.from.reporter(); r != nil {
			r.ReportSnapshotFinish(peer)
		}
	}
}

// sendLoop owns one peer's stream. It coalesces everything queued into one
// batch per flush, which is the point of sharing a queue across groups: a
// node with 64 partitions sends one frame per heartbeat interval, not 64.
func (t *Transport) sendLoop(peer uint64, q chan *queued) {
	defer t.wg.Done()
	var stream *peerStream
	// held is a snapshot drained into the last batch's pass, for the next.
	var held *queued
	defer func() {
		if stream != nil {
			stream.close()
		}
	}()

	for {
		// Checked BEFORE the receive: a paused loop that read first and
		// discarded afterwards would drain the very queue a test is trying
		// to fill.
		if t.paused.Load() {
			select {
			case <-t.stop:
				return
			case <-time.After(time.Millisecond):
			}
			continue
		}
		first := held
		held = nil
		if first == nil {
			select {
			case <-t.stop:
				return
			case first = <-q:
			}
		}

		items := []*queued{first}
		// Drain whatever else is already waiting. Non-blocking: this is a
		// coalescing pass, not a wait for more work. A snapshot goes in a
		// batch of its own: it may be nearly the frame cap by itself (see
		// MaxSnapshotBytes), and one beside it would push the frame over.
	drain:
		for !first.snap && len(items) < t.opts.BatchMax {
			select {
			case m := <-q:
				if m.snap {
					held = m
					break drain
				}
				items = append(items, m)
			default:
				break drain
			}
		}
		batch := &RaftBatch{From: t.reg.Self(), Msgs: make([]*GroupMessage, len(items))}
		for i, it := range items {
			batch.Msgs[i] = it.gm
		}

		if stream == nil {
			stream = t.openStream(peer)
			if stream == nil {
				t.dropN(peer, uint64(len(batch.Msgs)))
				t.failed(peer, items, true)
				continue
			}
		}
		if err := stream.Send(batch); err != nil {
			// The stream is gone. Drop this batch and reopen on the next
			// one: retrying here would block the queue behind a peer that
			// may be down for minutes, and raft resends regardless.
			stream.close()
			stream = nil
			t.dropN(peer, uint64(len(batch.Msgs)))
			t.failed(peer, items, true)
			continue
		}
		t.sent(peer, items)
	}
}

// peerStream is one open stream plus the cancel that ends its ack reader,
// so a reconnect does not leak the goroutine.
type peerStream struct {
	RaftTransport_StreamClient
	cancel context.CancelFunc
}

func (s *peerStream) close() {
	s.cancel()
	_ = s.CloseSend()
}

// openStream establishes the peer stream, returning nil when the peer is
// unreachable. No backoff loop: grpc.ClientConn reconnects underneath, and
// the next queued message retries.
//
// The stream is long-lived and exempt from the deadline rule; it is torn down
// by Close, via the transport-wide context, not by a timer. Its own context
// is derived from the transport's so that tearing the stream down also kills
// the ack reader — a peer that flaps reconnects often, and an uncancelled
// reader would leak a goroutine on every reconnect.
func (t *Transport) openStream(peer uint64) *peerStream {
	p, err := t.reg.Peer(peer)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(t.ctx)
	s, err := p.Client().Stream(ctx)
	if err != nil {
		cancel()
		return nil
	}
	ps := &peerStream{RaftTransport_StreamClient: s, cancel: cancel}
	go t.readAcks(peer, ps)
	return ps
}

// readAcks drains the server's per-batch acks for the life of the stream.
//
// Draining is not optional bookkeeping. The server sends one ack per batch,
// and an ack nobody reads still occupies the stream's flow-control window:
// gRPC returns stream-level window updates only as the application reads.
// Once the window fills, the server's Send blocks, its handler stops
// reading, and this node goes silently deaf to the peer — no error on
// either side, the connection still established, both processes healthy.
// That is how a PD cluster lost its leader for good mid-run: every stream
// wedged, one unread ack at a time, while the nodes kept campaigning into
// the void.
func (t *Transport) readAcks(peer uint64, s *peerStream) {
	for {
		ack, err := s.Recv()
		if err != nil {
			// The stream is dead; the sender reopens on its next Send
			// error, and Close's context cancel ends this goroutine.
			return
		}
		if e := ack.GetError(); e != "" {
			log.Printf("rpc: node %d reports: %s", peer, e)
		}
		// A snapshot the peer refused never reached its group there; the
		// sender's raft must hear so, or it waits on it for good.
		for _, group := range ack.GetRefusedSnapshots() {
			t.groupsMu.Lock()
			g := t.groups[group]
			t.groupsMu.Unlock()
			if g == nil {
				continue
			}
			if r := g.reporter(); r != nil {
				r.ReportSnapshotFailure(peer)
			}
		}
	}
}

// Close stops every sender. Idempotent.
func (t *Transport) Close() {
	t.closeOnce.Do(func() {
		close(t.stop)
		t.cancel() // tears down every peer stream
		t.wg.Wait()
	})
}

// --- test seams ---------------------------------------------------------

// dropped reports how many messages have been discarded.
func (t *Transport) dropped() uint64 { return t.drops.Load() }

// queueFor exposes a peer's queue so a test can observe what was enqueued
// without a live peer on the other end.
func (t *Transport) queueFor(peer uint64) chan *queued { return t.queues[peer] }

// newPausedTransport builds a transport whose send loops are parked before
// they start, so a test can fill a queue and then look at it without racing
// the goroutines whose job is to empty it.
//
// This replaces a pauseSenders() that set the flag after NewTransport had
// already returned and slept 10ms hoping the loops would notice. A loop
// blocked on its queue receive never notices, and no sleep makes it notice:
// it wakes only when a message arrives, and then it has already taken the
// message. That race made TestForGroupTagsMessages fail with "nothing was
// queued" whenever a sender won the start-up scramble.
func newPausedTransport(reg *Registry, opts TransportOptions) *Transport {
	return newTransport(reg, opts, true)
}

package rpc

import (
	"context"
	"errors"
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
	// Snapshots serves the copy files a descriptor MsgSnap names. Nil means
	// such a MsgSnap cannot be sent and is reported failed at once.
	Snapshots SnapshotFiles
	// MaxSnapshotSends is how many copies may be on the wire at once; 0
	// means 2. Further transfers wait their turn.
	MaxSnapshotSends int
	// SnapshotBytesPerSec caps the bandwidth of all copy transfers together;
	// 0 means no cap.
	SnapshotBytesPerSec int64
}

func (o TransportOptions) withDefaults() TransportOptions {
	if o.QueueDepth <= 0 {
		o.QueueDepth = 4096
	}
	if o.BatchMax <= 0 {
		o.BatchMax = 256
	}
	if o.MaxSnapshotSends <= 0 {
		o.MaxSnapshotSends = 2
	}
	return o
}

// Transport is the node's shared outbound path: one queue and one stream per
// PEER, carrying messages from every group on the node.
type Transport struct {
	reg  *Registry
	opts TransportOptions

	// queues holds one queue per peer: the seed's from the start, and a
	// peer resolved later (Registry.ResolveAsync) from its first message
	// after. qmu guards it, since send runs on every group's loop, and
	// qclosed keeps a sender from starting once Close is waiting on them.
	qmu     sync.RWMutex
	queues  map[uint64]chan *queued
	qclosed bool
	// quits stops one peer's sender: closed by retire, when PD has retired
	// the peer or no longer knows it. Guarded by qmu.
	quits map[uint64]chan struct{}
	stop  chan struct{}
	// ctx bounds every peer stream; cancelled by Close.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	drops  atomic.Uint64
	paused atomic.Bool

	closeOnce sync.Once

	// xfers tracks the copy transfers. xferMu orders their wg.Add against
	// Close's Wait, which a bare WaitGroup does not.
	xferMu     sync.Mutex
	xferClosed bool
	xfers      sync.WaitGroup
	sendSlots  chan struct{}
	pace       *pacer
	// waitingSends counts transfers parked for a send slot. It exists for
	// tests, which cannot otherwise tell a transfer that is waiting from one
	// that has not started yet.
	waitingSends atomic.Int64
	// copiesSent counts the copies delivered whole, and copiesResumed the transfers
	// that started past the first byte because the receiver already held
	// part of the copy. See CopyStats.
	copiesSent, copiesResumed atomic.Uint64
}

// CopyStats is what a node's transport has done with copies since it
// started.
type CopyStats struct {
	// Sent is how many copies reached a receiver whole and were handed to
	// its group.
	Sent uint64
	// Resumed is how many transfers began part way through their copy,
	// from bytes the receiver kept from an earlier, broken transfer.
	Resumed uint64
}

// CopyStats reports the copy transfers this transport has made.
func (t *Transport) CopyStats() CopyStats {
	return CopyStats{Sent: t.copiesSent.Load(), Resumed: t.copiesResumed.Load()}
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
		quits:  map[uint64]chan struct{}{},
		stop:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,

		sendSlots: make(chan struct{}, opts.MaxSnapshotSends),
		pace:      newPacer(opts.SnapshotBytesPerSec),
	}
	// Stored before a single loop starts, so the first thing each one does
	// is check this and park.
	t.paused.Store(paused)
	for _, id := range reg.IDs() {
		t.startPeerLocked(id)
	}
	reg.addRetireHook(t.retire)
	return t
}

// retire stops id's sender, if it has one, and removes its queue: PD has
// retired the peer or no longer knows it, so nothing will be sent to it
// again, and a sender left idling would live as long as the node. The
// sender fails whatever is still queued as unreachable. A message placed
// on the queue between its removal and the sender's last drain goes
// unreported; it was addressed to a node raft is no longer to reach.
func (t *Transport) retire(id uint64) {
	t.qmu.Lock()
	defer t.qmu.Unlock()
	quit, ok := t.quits[id]
	if !ok {
		return
	}
	delete(t.queues, id)
	delete(t.quits, id)
	close(quit)
}

// startPeerLocked makes a peer's queue and starts its sender. The caller
// holds qmu for writing (or is the constructor, before anything can run).
func (t *Transport) startPeerLocked(id uint64) chan *queued {
	q, quit := make(chan *queued, t.opts.QueueDepth), make(chan struct{})
	t.queues[id], t.quits[id] = q, quit
	t.wg.Add(1)
	go t.sendLoop(id, q, quit)
	return q
}

// queue returns a peer's queue, starting one for a peer the registry has
// resolved since the transport started. A peer it has no address for gets
// none: a lookup is started in the background instead, and the caller
// drops the message for raft to resend. Never blocks on the network: send
// runs on a group's loop.
func (t *Transport) queue(to uint64) (chan *queued, bool) {
	t.qmu.RLock()
	q, ok := t.queues[to]
	t.qmu.RUnlock()
	if ok {
		return q, true
	}
	if !t.reg.Known(to) {
		t.reg.ResolveAsync(to)
		return nil, false
	}
	t.qmu.Lock()
	defer t.qmu.Unlock()
	if q, ok := t.queues[to]; ok {
		return q, true
	}
	if t.qclosed {
		return nil, false
	}
	return t.startPeerLocked(to), true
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
	return &groupTransport{t: t, group: group}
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
		d, isCopy := copyDescriptor(m)
		if isCopy && t.opts.Snapshots == nil {
			// Nothing can serve the file, so say so now rather than leave
			// raft waiting on a snapshot that will never move.
			t.failed(to, []*queued{item}, false)
			continue
		}
		q, ok := t.queue(to)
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
			// (An unknown peer is being looked up meanwhile: see queue.)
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
		if isCopy {
			// A copy never goes on the raft stream: it would hold up every
			// heartbeat behind it. A background sender takes it instead.
			t.startTransfer(from, to, b, d)
			continue
		}
		// Anything else, a MsgSnap with its data in line among them, goes
		// on the raft stream. Only PD's group sends such a MsgSnap.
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
//
// It returns on Close, or when quit closes (retire), failing whatever is
// still queued as unreachable.
func (t *Transport) sendLoop(peer uint64, q chan *queued, quit chan struct{}) {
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
			case <-quit:
				t.abandon(peer, q, held)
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
			case <-quit:
				t.abandon(peer, q, nil)
				return
			case first = <-q:
			}
		}

		items := []*queued{first}
		// Drain whatever else is already waiting. Non-blocking: this is a
		// coalescing pass, not a wait for more work. A snapshot carried in
		// line goes in a batch of its own: it may be large, and one beside
		// it could push the frame over the cap. Only PD's group sends one,
		// a dump of its whole in-memory state; this path is live for PD,
		// while a partition's copy goes on its own stream (startTransfer).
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

// abandon fails everything left on a retired peer's queue, and held if
// set, as unreachable: raft must not wait on a snapshot to a node it will
// never reach.
func (t *Transport) abandon(peer uint64, q chan *queued, held *queued) {
	var items []*queued
	if held != nil {
		items = append(items, held)
	}
	for {
		select {
		case it := <-q:
			items = append(items, it)
			continue
		default:
		}
		break
	}
	t.dropN(peer, uint64(len(items)))
	t.failed(peer, items, true)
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
	// Off the raft loop: a peer forgotten below is looked up again inline.
	p, err := t.reg.Peer(peer)
	if err != nil {
		// PD does not know it (or it is backing off already): asked
		// again on the backoff's schedule, not for every batch.
		if errors.Is(err, ErrUnknownPeer) {
			t.reg.lookupFailed(peer)
		}
		return nil
	}
	ctx, cancel := context.WithCancel(t.ctx)
	s, err := p.Client().Stream(ctx)
	if err != nil {
		cancel()
		// A failed dial. An address PD gave is dropped, so the next
		// attempt asks again: the node may have moved, or retired, and a
		// retired store must not be dialled for ever on an address it
		// gave while it was live. The id is backed off meanwhile, so a
		// peer that refuses is not redialled on every send. A configured
		// address is kept, and left to gRPC's own backoff.
		if t.ctx.Err() == nil {
			t.reg.DialFailed(peer)
		}
		return nil
	}
	t.reg.DialSucceeded(peer)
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
	}
}

// Close stops every sender. Idempotent.
func (t *Transport) Close() {
	t.closeOnce.Do(func() {
		t.qmu.Lock()
		t.qclosed = true
		t.qmu.Unlock()
		close(t.stop)
		t.cancel() // tears down every peer stream
		t.xferMu.Lock()
		t.xferClosed = true
		t.xferMu.Unlock()
		t.wg.Wait()
		t.xfers.Wait()
	})
}

// --- test seams ---------------------------------------------------------

// dropped reports how many messages have been discarded.
func (t *Transport) dropped() uint64 { return t.drops.Load() }

// queueFor exposes a peer's queue so a test can observe what was enqueued
// without a live peer on the other end.
func (t *Transport) queueFor(peer uint64) chan *queued {
	t.qmu.RLock()
	defer t.qmu.RUnlock()
	return t.queues[peer]
}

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

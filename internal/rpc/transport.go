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

	queues map[uint64]chan *GroupMessage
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
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{
		reg:    reg,
		opts:   opts,
		queues: map[uint64]chan *GroupMessage{},
		stop:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
	for _, id := range reg.IDs() {
		q := make(chan *GroupMessage, opts.QueueDepth)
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
func (t *Transport) ForGroup(group uint64) raftx.Transport {
	return groupTransport{t: t, group: group}
}

type groupTransport struct {
	t     *Transport
	group uint64
}

func (g groupTransport) Send(msgs []*raftpb.Message) { g.t.send(g.group, msgs) }

// send enqueues messages, dropping any it cannot place immediately.
//
// This runs on the group's loop goroutine. It must not block: that goroutine
// also services Propose, Step and every Ready, so a Send that waits on a
// slow peer stops the whole partition.
func (t *Transport) send(group uint64, msgs []*raftpb.Message) {
	for _, m := range msgs {
		to := m.GetTo()
		q, ok := t.queues[to]
		if !ok {
			// Not in the topology, or addressed to this node. Either way
			// there is nowhere to put it.
			t.drop(to)
			continue
		}
		b, err := proto.Marshal(m)
		if err != nil {
			t.drop(to)
			continue
		}
		select {
		case q <- &GroupMessage{Group: group, Msg: b}:
		default:
			// Queue full. Safe: raft retransmits anything unacknowledged.
			// Costly and invisible without the metric, hence the counter.
			t.drop(to)
		}
	}
}

func (t *Transport) drop(peer uint64) {
	t.drops.Add(1)
	obs.RPCDropped.WithLabelValues(strconv.FormatUint(peer, 10)).Inc()
}

// sendLoop owns one peer's stream. It coalesces everything queued into one
// batch per flush, which is the point of sharing a queue across groups: a
// node with 64 partitions sends one frame per heartbeat interval, not 64.
func (t *Transport) sendLoop(peer uint64, q chan *GroupMessage) {
	defer t.wg.Done()
	var stream *peerStream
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
		var first *GroupMessage
		select {
		case <-t.stop:
			return
		case first = <-q:
		}

		batch := &RaftBatch{From: t.reg.Self(), Msgs: []*GroupMessage{first}}
		// Drain whatever else is already waiting. Non-blocking: this is a
		// coalescing pass, not a wait for more work.
	drain:
		for len(batch.Msgs) < t.opts.BatchMax {
			select {
			case m := <-q:
				batch.Msgs = append(batch.Msgs, m)
			default:
				break drain
			}
		}

		if stream == nil {
			stream = t.openStream(peer)
			if stream == nil {
				t.drops.Add(uint64(len(batch.Msgs)))
				continue
			}
		}
		if err := stream.Send(batch); err != nil {
			// The stream is gone. Drop this batch and reopen on the next
			// one: retrying here would block the queue behind a peer that
			// may be down for minutes, and raft resends regardless.
			stream.close()
			stream = nil
			t.drops.Add(uint64(len(batch.Msgs)))
		}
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
func (t *Transport) queueFor(peer uint64) chan *GroupMessage { return t.queues[peer] }

// pauseSenders stops the send loops from draining, so a test can fill a
// queue deterministically.
func (t *Transport) pauseSenders() {
	t.paused.Store(true)
	// Give the loops a moment to observe the flag before the queue fills.
	time.Sleep(10 * time.Millisecond)
}

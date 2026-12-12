package rpc

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftx"
)

// recordingRouter captures what the server side delivered.
type recordingRouter struct {
	mu   sync.Mutex
	got  []uint64 // group ids, in arrival order
	msgs []*raftpb.Message
}

func (r *recordingRouter) Deliver(group uint64, m *raftpb.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, group)
	r.msgs = append(r.msgs, m)
	return nil
}

func (r *recordingRouter) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

func msg(to uint64) *raftpb.Message {
	t := raftpb.MsgHeartbeat
	return &raftpb.Message{Type: &t, To: proto.Uint64(to), From: proto.Uint64(1)}
}

// The group adapter is what supplies the tag raftx.Transport cannot carry.
func TestForGroupTagsMessages(t *testing.T) {
	r := testRegistry(t)
	// Parked before the senders start, or this transport's own sender
	// goroutine drains the queue before the assertion can look at it.
	tr := newPausedTransport(r, TransportOptions{QueueDepth: 16, BatchMax: 8})
	defer tr.Close()

	tr.ForGroup(42).Send([]*raftpb.Message{msg(2)})

	gm := waitForQueued(t, tr, 2)
	if gm.GetGroup() != 42 {
		t.Errorf("queued message carries group %d, want 42", gm.GetGroup())
	}
	var decoded raftpb.Message
	if err := proto.Unmarshal(gm.GetMsg(), &decoded); err != nil {
		t.Fatalf("the queued payload is not a raftpb.Message: %v", err)
	}
	if decoded.GetTo() != 2 {
		t.Errorf("decoded To = %d, want 2", decoded.GetTo())
	}
}

// Send is called on the group's loop goroutine. If it can block, one slow
// peer stops that partition's elections, writes and applies.
func TestSendNeverBlocksWhenTheQueueIsFull(t *testing.T) {
	r := testRegistry(t)
	// Nothing drains, so the queue fills and stays full.
	tr := newPausedTransport(r, TransportOptions{QueueDepth: 4, BatchMax: 1})
	defer tr.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		g := tr.ForGroup(1)
		for i := 0; i < 1000; i++ {
			g.Send([]*raftpb.Message{msg(2)})
		}
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Send blocked on a full queue — this deadlocks a partition")
	}
	if tr.dropped() == 0 {
		t.Error("nothing was counted as dropped, so the drop path is untested")
	}
}

// A message for a node that is not in the topology must be dropped and
// counted, not panic and not silently vanish.
func TestSendToUnknownPeerIsDroppedNotFatal(t *testing.T) {
	r := testRegistry(t)
	tr := NewTransport(r, TransportOptions{QueueDepth: 4, BatchMax: 1})
	defer tr.Close()
	tr.ForGroup(1).Send([]*raftpb.Message{msg(99)})
	if tr.dropped() == 0 {
		t.Error("a message to an unknown peer was not counted as dropped")
	}
}

// etcd raft never emits self-directed messages in Ready.Messages — self
// traffic is applied in-process via stepsOnAdvance, and raft.send panics on
// a self-addressed message rather than queueing one. (Routing one back
// through Step here would also deadlock: send runs on the group's loop
// goroutine, which Step waits on.) So a message addressed to this node has
// no queue — Registry.IDs excludes self, so no sender exists for it — and
// is dropped and counted like any other undeliverable message.
func TestSendToSelfIsDroppedNotRouted(t *testing.T) {
	r := testRegistry(t) // self is 1
	tr := newPausedTransport(r, TransportOptions{QueueDepth: 16, BatchMax: 8})
	defer tr.Close()

	if q := tr.queueFor(1); q != nil {
		t.Fatal("there is a send queue for self; Registry.IDs must exclude it")
	}
	before := tr.dropped()
	tr.ForGroup(1).Send([]*raftpb.Message{msg(1)})
	if tr.dropped() == before {
		t.Error("a self-directed message was not counted as dropped")
	}
}

// The server half must demultiplex a batch back to the right groups.
func TestServerDemultiplexesABatch(t *testing.T) {
	router := &recordingRouter{}
	srv := NewServer(router)

	batch := &RaftBatch{From: 2, Msgs: []*GroupMessage{
		{Group: 7, Msg: mustMarshal(t, msg(1))},
		{Group: 9, Msg: mustMarshal(t, msg(1))},
		{Group: 7, Msg: mustMarshal(t, msg(1))},
	}}
	ack, err := srv.deliverBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if ack.GetAccepted() != 3 {
		t.Errorf("accepted = %d, want 3", ack.GetAccepted())
	}
	if router.count() != 3 {
		t.Fatalf("router saw %d messages, want 3", router.count())
	}
	router.mu.Lock()
	got := append([]uint64(nil), router.got...)
	router.mu.Unlock()
	want := []uint64{7, 9, 7}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("message %d went to group %d, want %d", i, got[i], want[i])
		}
	}
}

// A corrupt payload must not take the server down: one bad frame from one
// peer would otherwise stop every partition on the node.
func TestServerRejectsAnUndecodableMessage(t *testing.T) {
	router := &recordingRouter{}
	srv := NewServer(router)
	ack, err := srv.deliverBatch(&RaftBatch{From: 2, Msgs: []*GroupMessage{
		{Group: 7, Msg: []byte("not a protobuf message at all")},
	}})
	if err != nil {
		t.Fatalf("deliverBatch returned a fatal error: %v", err)
	}
	if ack.GetError() == "" {
		t.Error("a corrupt message was accepted silently")
	}
	if router.count() != 0 {
		t.Error("a corrupt message reached the router")
	}
}

// The ack must name the failure counts, not just the first error: a
// firstErr-only ack lets a batch that is half garbage look like a batch
// with one bad frame.
func TestServerAckNamesFailureCounts(t *testing.T) {
	router := &recordingRouter{}
	srv := NewServer(router)
	ack, err := srv.deliverBatch(&RaftBatch{From: 2, Msgs: []*GroupMessage{
		{Group: 7, Msg: mustMarshal(t, msg(1))},
		{Group: 7, Msg: []byte("not a protobuf message at all")},
		{Group: 9, Msg: mustMarshal(t, msg(1))},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if ack.GetAccepted() != 2 {
		t.Errorf("accepted = %d, want 2", ack.GetAccepted())
	}
	if got := ack.GetError(); got == "" {
		t.Error("a batch with a corrupt frame reported no error")
	} else if !containsCount(got) {
		t.Errorf("ack error %q names no failure counts", got)
	}

	// A clean batch reports no error at all.
	clean, err := srv.deliverBatch(&RaftBatch{From: 2, Msgs: []*GroupMessage{
		{Group: 7, Msg: mustMarshal(t, msg(1))},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if clean.GetError() != "" {
		t.Errorf("clean batch ack carries an error: %q", clean.GetError())
	}
}

func containsCount(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			return true
		}
	}
	return false
}

func mustMarshal(t *testing.T, m *raftpb.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The server answers every batch with an ack. If the client never reads
// them, the stream's flow-control window fills with unread acks, the
// server's Send blocks, and its handler stops reading — every later message
// from the peer is silently unread, with no error on either side. That is
// how a long-lived PD stream went deaf mid-run while the connection stayed
// established and both processes stayed healthy.
//
// The window cannot be shrunk below gRPC's 64KB floor, so the test sends
// enough batches that the acks alone exceed it several times over. A static
// window keeps BDP from growing it mid-test.
func TestStreamKeepsDeliveringAfterAWindowfulOfAcks(t *testing.T) {
	router := &recordingRouter{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer(ServerOptions()...)
	RegisterRaftTransportServer(gsrv, NewServer(router))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)

	reg, err := NewRegistry(1, map[uint64]string{
		1: "127.0.0.1:0",
		2: lis.Addr().String(),
	},
		// 64KB is gRPC's smallest honoured window. Static, so BDP cannot
		// grow it: the wedge then bites at a deterministic point.
		grpc.WithInitialWindowSize(1<<16),
		grpc.WithInitialConnWindowSize(1<<16),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	// One message per batch, so every message costs one ack. The queue must
	// hold the whole run: a drop would fail the count for the wrong reason.
	const total = 20000
	tr := NewTransport(reg, TransportOptions{QueueDepth: total + 1024, BatchMax: 1})
	defer tr.Close()

	g := tr.ForGroup(1)
	for i := 0; i < total; i++ {
		g.Send([]*raftpb.Message{msg(2)})
	}

	deadline := time.Now().Add(30 * time.Second)
	for router.count() < total {
		if time.Now().After(deadline) {
			t.Fatalf("delivery stalled at %d of %d messages: the server "+
				"stopped reading once its ack window filled, because the "+
				"client never read the acks", router.count(), total)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitForQueued pops the next message queued for a peer, failing the test if
// none arrives.
func waitForQueued(t *testing.T, tr *Transport, peer uint64) *GroupMessage {
	t.Helper()
	select {
	case q := <-tr.queueFor(peer):
		return q.gm
	case <-time.After(2 * time.Second):
		t.Fatal("nothing was queued")
		return nil
	}
}

// recordingReporter captures what a transport reported to its group.
type recordingReporter struct {
	mu          sync.Mutex
	unreachable []uint64
	snapFailed  []uint64
	snapSent    []uint64
}

func (r *recordingReporter) ReportSnapshotFinish(to uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapSent = append(r.snapSent, to)
}

func (r *recordingReporter) sent(to uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return count(r.snapSent, to)
}

func count(ids []uint64, to uint64) int {
	n := 0
	for _, id := range ids {
		if id == to {
			n++
		}
	}
	return n
}

func (r *recordingReporter) ReportUnreachable(to uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unreachable = append(r.unreachable, to)
}

func (r *recordingReporter) ReportSnapshotFailure(to uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapFailed = append(r.snapFailed, to)
}

func (r *recordingReporter) snapshotsFailed(to uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, id := range r.snapFailed {
		if id == to {
			n++
		}
	}
	return n
}

func snapMsg(to uint64) *raftpb.Message {
	t := raftpb.MsgSnap
	return &raftpb.Message{Type: &t, To: proto.Uint64(to), From: proto.Uint64(1)}
}

// A snapshot the transport could not deliver is reported to its group as a
// snapshot failure: raft otherwise keeps the follower in StateSnapshot,
// sending it nothing, waiting for a snapshot that never arrived. Every
// drop path reports -- no peer, a full queue, and a peer that cannot be
// reached -- and an ordinary message dropped is not a snapshot failure.
func TestADroppedSnapshotIsReportedToItsGroup(t *testing.T) {
	r := testRegistry(t)
	t.Run("unknown peer", func(t *testing.T) {
		tr := newPausedTransport(r, TransportOptions{QueueDepth: 4, BatchMax: 1})
		defer tr.Close()
		g, rep := tr.ForGroup(1), &recordingReporter{}
		g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)
		g.Send([]*raftpb.Message{snapMsg(99), msg(99)})
		if rep.snapshotsFailed(99) != 1 {
			t.Errorf("snapshot failures reported for 99: %v, want one", rep.snapFailed)
		}
	})
	t.Run("full queue", func(t *testing.T) {
		tr := newPausedTransport(r, TransportOptions{QueueDepth: 1, BatchMax: 1})
		defer tr.Close()
		g, rep := tr.ForGroup(1), &recordingReporter{}
		g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)
		g.Send([]*raftpb.Message{msg(2), snapMsg(2)})
		if rep.snapshotsFailed(2) != 1 {
			t.Errorf("snapshot failures reported for 2: %v, want one", rep.snapFailed)
		}
		// A full queue is this node's backlog, not the peer being down.
		rep.mu.Lock()
		defer rep.mu.Unlock()
		if len(rep.unreachable) != 0 {
			t.Errorf("a full queue reported the peer unreachable: %v", rep.unreachable)
		}
	})
	t.Run("unreachable peer", func(t *testing.T) {
		tr := NewTransport(r, TransportOptions{QueueDepth: 16, BatchMax: 8}) // nothing listens at peer 2
		defer tr.Close()
		g, rep := tr.ForGroup(1), &recordingReporter{}
		g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)
		g.Send([]*raftpb.Message{snapMsg(2)})
		deadline := time.Now().Add(10 * time.Second)
		for rep.snapshotsFailed(2) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("a snapshot to an unreachable peer was dropped without a report")
			}
			time.Sleep(10 * time.Millisecond)
		}
		rep.mu.Lock()
		defer rep.mu.Unlock()
		if len(rep.unreachable) == 0 {
			t.Error("the unreachable peer was not reported unreachable")
		}
	})
}


// refusingRouter refuses every message for one group, as a node does for a
// group it does not host or is stopping.
type refusingRouter struct {
	recordingRouter
	refuse uint64
}

func (r *refusingRouter) Deliver(group uint64, m *raftpb.Message) error {
	if group == r.refuse {
		return errors.New("group not hosted")
	}
	return r.recordingRouter.Deliver(group, m)
}

// liveTransport is a transport from node 1 to a real server for node 2.
func liveTransport(t *testing.T, router Router) *Transport {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer(ServerOptions()...)
	RegisterRaftTransportServer(gsrv, NewServer(router))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0", 2: lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	tr := NewTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)
	return tr
}

// A snapshot written to the peer's stream is reported sent
// (SnapshotFinish), as etcd's rafthttp does once the write returns: raft
// then probes the follower instead of waiting for it, which recovers from a
// snapshot lost afterwards (the peer died mid-transfer). An ordinary
// message is not reported at all.
func TestASentSnapshotIsReportedSent(t *testing.T) {
	router := &recordingRouter{}
	tr := liveTransport(t, router)
	g, rep := tr.ForGroup(1), &recordingReporter{}
	g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)
	g.Send([]*raftpb.Message{msg(2), snapMsg(2)})
	deadline := time.Now().Add(10 * time.Second)
	for rep.sent(2) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("a snapshot written to the stream was never reported sent")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rep.sent(2) != 1 || rep.snapshotsFailed(2) != 0 {
		t.Errorf("reports for 2: sent %v failed %v, want one sent", rep.snapSent, rep.snapFailed)
	}
}

// A snapshot the receiving node refused (its Deliver failed: the group is
// not hosted there, or is stopping) is reported as a snapshot failure once
// the batch's ack says so, so raft sends another rather than waiting.
func TestASnapshotTheReceiverRefusedIsReportedFailed(t *testing.T) {
	router := &refusingRouter{refuse: 5}
	tr := liveTransport(t, router)
	g, rep := tr.ForGroup(5), &recordingReporter{}
	g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)
	other, orep := tr.ForGroup(6), &recordingReporter{}
	other.(interface{ SetReporter(raftx.Reporter) }).SetReporter(orep)
	g.Send([]*raftpb.Message{snapMsg(2)})
	other.Send([]*raftpb.Message{snapMsg(2)})
	deadline := time.Now().Add(10 * time.Second)
	for rep.snapshotsFailed(2) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("a snapshot the receiver refused was never reported failed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitFor := time.Now().Add(10 * time.Second)
	for router.count() == 0 && time.Now().Before(waitFor) {
		time.Sleep(5 * time.Millisecond)
	}
	if orep.snapshotsFailed(2) != 0 {
		t.Errorf("group 6's snapshot was delivered but reported failed: %v", orep.snapFailed)
	}
}

// A snapshot as large as one may be reaches the peer when other messages
// were queued beside it: it is sent in a frame of its own.
func TestASnapshotAtTheLimitIsSentAlone(t *testing.T) {
	router := &recordingRouter{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer(ServerOptions()...)
	RegisterRaftTransportServer(gsrv, NewServer(router))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0", 2: lis.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	tr := newTransport(reg, TransportOptions{}, true) // parked: all of it queues first
	t.Cleanup(tr.Close)
	g, rep := tr.ForGroup(1), &recordingReporter{}
	g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)

	big := func() *raftpb.Message {
		m := msg(2)
		m.Entries = []*raftpb.Entry{{Data: make([]byte, 1<<20)}}
		return m
	}
	snap := snapMsg(2)
	snap.Snapshot = &raftpb.Snapshot{Data: make([]byte, MaxSnapshotBytes)}
	g.Send([]*raftpb.Message{big(), big(), snap, big(), big()})
	tr.paused.Store(false)

	deadline := time.Now().Add(20 * time.Second)
	for router.count() < 5 {
		if time.Now().After(deadline) || rep.snapshotsFailed(2) > 0 {
			t.Fatalf("delivered %d of 5; snapshot failures %d", router.count(), rep.snapshotsFailed(2))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

package rpc

import (
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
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
	tr := NewTransport(r, TransportOptions{QueueDepth: 16, BatchMax: 8})
	defer tr.Close()
	// Paused, or this transport's own sender goroutine drains the queue
	// before the assertion can look at it.
	tr.pauseSenders()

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
	tr := NewTransport(r, TransportOptions{QueueDepth: 4, BatchMax: 1})
	defer tr.Close()
	tr.pauseSenders() // nothing drains, so the queue fills and stays full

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

func mustMarshal(t *testing.T, m *raftpb.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// waitForQueued pops the next message queued for a peer, failing the test if
// none arrives.
func waitForQueued(t *testing.T, tr *Transport, peer uint64) *GroupMessage {
	t.Helper()
	select {
	case gm := <-tr.queueFor(peer):
		return gm
	case <-time.After(2 * time.Second):
		t.Fatal("nothing was queued")
		return nil
	}
}

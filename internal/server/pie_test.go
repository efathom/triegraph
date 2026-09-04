package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

func TestPieServerDeliversMessagesToTheirPartition(t *testing.T) {
	s := NewPieServer("run-1")
	payload := pie.Uint64Codec{}.Encode(7)
	_, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: payload}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := s.Inbox(pie.PartitionID(2), 0)
	if len(got) != 1 || got[0].Vertex != 9 || string(got[0].Payload) != string(payload) {
		t.Fatalf("inbox = %+v, want one message for vertex 9 with payload %v", got, payload)
	}
}

// REGRESSION: a retried batch must not be counted twice. A duplicated
// residue silently corrupts an aggregate — a wrong answer with no error.
func TestPieServerDropsADuplicateBatch(t *testing.T) {
	s := NewPieServer("run-1")
	req := &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: pie.Uint64Codec{}.Encode(7)}},
	}
	first, err := s.Deliver(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if !first.GetAccepted() {
		t.Fatal("the first delivery was not accepted")
	}
	second, err := s.Deliver(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if second.GetAccepted() {
		t.Error("a replayed batch was accepted a second time")
	}
	if got := len(s.Inbox(pie.PartitionID(2), 0)); got != 1 {
		t.Errorf("inbox holds %d messages after a replay, want 1", got)
	}
}

// REGRESSION: gRPC handlers for the same server run concurrently, and a
// retry can race its original — both can be in flight at once, not just one
// after the other. Only the mutex stops both from reading "not seen yet"
// before either writes "seen". Fire the same batch from many goroutines and
// require the dedup guarantee to hold under real concurrency, not just when
// called sequentially.
func TestPieServerDeliverIsSafeUnderConcurrentDuplicates(t *testing.T) {
	s := NewPieServer("run-1")
	req := &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: pie.Uint64Codec{}.Encode(7)}},
	}

	const n = 50
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := s.Deliver(context.Background(), req)
			if err != nil {
				t.Error(err)
				return
			}
			if resp.GetAccepted() {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := accepted.Load(); got != 1 {
		t.Errorf("accepted count = %d across %d concurrent deliveries of the same batch, want exactly 1", got, n)
	}
	if got := len(s.Inbox(pie.PartitionID(2), 0)); got != 1 {
		t.Errorf("inbox holds %d messages after %d concurrent deliveries of the same batch, want 1", got, n)
	}
}

// REGRESSION: Inbox must return a deep copy. The copy used to be shallow,
// so RawMsg.Payload still aliased server memory: a caller that retained or
// mutated the returned payload corrupted the server's own state, and a later
// Inbox for the same key observed the mutation.
func TestPieServerInboxReturnsDeepCopy(t *testing.T) {
	s := NewPieServer("run-1")
	payload := pie.Uint64Codec{}.Encode(7)
	_, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: payload}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := s.Inbox(pie.PartitionID(2), 0)
	if len(got) != 1 {
		t.Fatalf("inbox holds %d messages, want 1", len(got))
	}
	// Mutate what Inbox returned; the server must not observe it.
	for i := range got[0].Payload {
		got[0].Payload[i] ^= 0xff
	}
	got[0].Vertex = 12345
	again := s.Inbox(pie.PartitionID(2), 0)
	if len(again) != 1 || again[0].Vertex != 9 || string(again[0].Payload) != string(payload) {
		t.Fatalf("server state corrupted by caller mutation: %+v, want vertex 9 payload %v",
			again, payload)
	}
	// Mutating the request's bytes after Deliver must not affect the server either.
	payload[0] ^= 0xff
	third := s.Inbox(pie.PartitionID(2), 0)
	if string(third[0].Payload) == string(payload) {
		t.Fatal("server payload aliases the Deliver request's bytes")
	}
}

// A batch from another run must not land in this one's inbox.
func TestPieServerRejectsAForeignRun(t *testing.T) {
	s := NewPieServer("run-1")
	if _, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-2", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Payload: pie.Uint64Codec{}.Encode(7)}},
	}); err == nil {
		t.Fatal("a batch from run-2 was accepted by run-1's server")
	}
}

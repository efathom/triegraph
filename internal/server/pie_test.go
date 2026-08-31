package server

import (
	"context"
	"testing"

	"triegraph/internal/pie"
	"triegraph/internal/rpc"
)

func TestPieServerDeliversMessagesToTheirPartition(t *testing.T) {
	s := NewPieServer("run-1")
	_, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Value: 7}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := s.Inbox(pie.PartitionID(2), 0)
	if len(got) != 1 || got[0].Vertex != 9 || got[0].Value != 7 {
		t.Fatalf("inbox = %+v, want one message for vertex 9 value 7", got)
	}
}

// REGRESSION: a retried batch must not be counted twice. A duplicated
// residue silently corrupts an aggregate — a wrong answer with no error.
func TestPieServerDropsADuplicateBatch(t *testing.T) {
	s := NewPieServer("run-1")
	req := &rpc.DeliverRequest{
		RunId: "run-1", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Value: 7}},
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

// A batch from another run must not land in this one's inbox.
func TestPieServerRejectsAForeignRun(t *testing.T) {
	s := NewPieServer("run-1")
	if _, err := s.Deliver(context.Background(), &rpc.DeliverRequest{
		RunId: "run-2", Superstep: 0, SrcPartition: 1,
		Msgs: []*rpc.PieMsg{{DstPartition: 2, Vertex: 9, Value: 7}},
	}); err == nil {
		t.Fatal("a batch from run-2 was accepted by run-1's server")
	}
}

package pie

import (
	"context"
	"testing"
	"time"
)

func TestInProcDeliversToTheDestinationPartition(t *testing.T) {
	x := NewInProc([]PartitionID{1, 2})
	ctx := context.Background()

	if err := x.For(1).Send(ctx, 0, []Msg{{Dst: 2, Vertex: 9, Value: 7}}); err != nil {
		t.Fatal(err)
	}
	x.Release(0)

	got, err := x.For(2).Recv(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Vertex != 9 || got[0].Value != 7 {
		t.Fatalf("partition 2 received %+v, want one message for vertex 9 value 7", got)
	}
	empty, err := x.For(1).Recv(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(empty) != 0 {
		t.Errorf("partition 1 received %+v; the message was addressed to 2", empty)
	}
}

// Recv must not return before the runtime releases the superstep, or a
// fragment could start the next superstep while messages are still landing.
func TestInProcRecvBlocksUntilReleased(t *testing.T) {
	x := NewInProc([]PartitionID{1, 2})
	ctx := context.Background()

	done := make(chan []Msg, 1)
	go func() {
		got, _ := x.For(2).Recv(ctx, 0)
		done <- got
	}()

	select {
	case <-done:
		t.Fatal("Recv returned before the superstep was released")
	case <-time.After(100 * time.Millisecond):
	}

	if err := x.For(1).Send(ctx, 0, []Msg{{Dst: 2, Vertex: 4, Value: 4}}); err != nil {
		t.Fatal(err)
	}
	x.Release(0)

	select {
	case got := <-done:
		if len(got) != 1 {
			t.Fatalf("got %d messages after release, want 1", len(got))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Recv never returned after release")
	}
}

func TestInProcCountsSentAndReceived(t *testing.T) {
	x := NewInProc([]PartitionID{1, 2})
	ctx := context.Background()
	if err := x.For(1).Send(ctx, 0, []Msg{{Dst: 2}, {Dst: 2}}); err != nil {
		t.Fatal(err)
	}
	if got := x.For(1).Sent(0); got != 2 {
		t.Errorf("Sent(0) = %d, want 2", got)
	}
	if got := x.For(2).Received(0); got != 2 {
		t.Errorf("Received(0) = %d, want 2 — the barrier compares these totals", got)
	}
}

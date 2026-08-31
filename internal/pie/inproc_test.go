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

// Release must be idempotent: calling it multiple times for the same superstep
// must not panic (no double-close of the gate channel).
func TestInProcReleaseIsIdempotent(t *testing.T) {
	x := NewInProc([]PartitionID{1, 2})
	ctx := context.Background()

	if err := x.For(1).Send(ctx, 0, []Msg{{Dst: 2, Vertex: 5, Value: 3}}); err != nil {
		t.Fatal(err)
	}

	// First release
	x.Release(0)

	// Second release should not panic
	x.Release(0)

	// Recv should still work after multiple releases
	got, err := x.For(2).Recv(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Vertex != 5 || got[0].Value != 3 {
		t.Fatalf("partition 2 received %+v, want one message for vertex 5 value 3", got)
	}
}

// Send must reject messages to unregistered destination partitions.
func TestInProcSendRejectsUnregisteredDestination(t *testing.T) {
	x := NewInProc([]PartitionID{1, 2})
	ctx := context.Background()

	// Try to send to partition 3, which was not registered
	err := x.For(1).Send(ctx, 0, []Msg{{Dst: 3, Vertex: 1, Value: 1}})
	if err == nil {
		t.Fatal("Send to unregistered partition 3 should return an error")
	}
	if err.Error() != "destination partition 3 not registered" {
		t.Errorf("got error %q, want 'destination partition 3 not registered'", err)
	}

	// Verify no message was sent (message to 2 should still work)
	if err := x.For(1).Send(ctx, 0, []Msg{{Dst: 2, Vertex: 1, Value: 1}}); err != nil {
		t.Fatal(err)
	}
	x.Release(0)
	got, err := x.For(2).Recv(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d messages, want 1", len(got))
	}
}

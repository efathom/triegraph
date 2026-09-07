package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func okHandler(ctx context.Context, req any) (any, error) { return "ok", nil }

// Spec §11.4: a unary RPC without a deadline is refused. A server goroutine
// held open by a client that never gives up is not recoverable from the
// server side.
func TestUnaryRejectsMissingDeadline(t *testing.T) {
	in := deadlineUnary()
	_, err := in(context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: "/triegraph.cluster.v1.Admin/Ping"}, okHandler)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v (code %s), want InvalidArgument", err, status.Code(err))
	}
	if !strings.Contains(err.Error(), "deadline") {
		t.Errorf("error does not say what is wrong: %v", err)
	}
}

// A deadline that is present but absurd is capped rather than refused:
// refusing would break a legitimate slow call, while an uncapped one is the
// same resource leak with extra steps.
func TestUnaryCapsAnOverlongDeadline(t *testing.T) {
	in := deadlineUnary()
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
	defer cancel()

	var got time.Duration
	_, err := in(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/x/Y"},
		func(ctx context.Context, req any) (any, error) {
			dl, ok := ctx.Deadline()
			if !ok {
				t.Fatal("the handler lost its deadline")
			}
			got = time.Until(dl)
			return nil, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if got > MaxDeadline+time.Second {
		t.Errorf("handler deadline = %v, want it capped at %v", got, MaxDeadline)
	}
}

// A deadline inside the cap is passed through untouched.
func TestUnaryLeavesAReasonableDeadlineAlone(t *testing.T) {
	in := deadlineUnary()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var got time.Duration
	if _, err := in(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/x/Y"},
		func(ctx context.Context, req any) (any, error) {
			dl, _ := ctx.Deadline()
			got = time.Until(dl)
			return nil, nil
		}); err != nil {
		t.Fatal(err)
	}
	if got < time.Second || got > 3*time.Second {
		t.Errorf("handler deadline = %v, want ~2s (untouched)", got)
	}
}

// The raft stream must be exempt. A deadline on it would tear down every
// peer connection on a timer, which is the opposite of what a transport is
// for.
func TestStreamExemptsLongLivedMethods(t *testing.T) {
	in := deadlineStream()
	called := false
	err := in(nil, fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: RaftStreamMethod},
		func(srv any, ss grpc.ServerStream) error { called = true; return nil })
	if err != nil {
		t.Fatalf("the raft stream was rejected: %v", err)
	}
	if !called {
		t.Error("handler was not invoked")
	}
}

// Any other stream is held to the same rule as a unary call.
func TestStreamRejectsMissingDeadlineOnOtherMethods(t *testing.T) {
	in := deadlineStream()
	err := in(nil, fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: "/triegraph.cluster.v1.Bulk/Load"},
		func(srv any, ss grpc.ServerStream) error { return nil })
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("err = %v (code %s), want InvalidArgument", err, status.Code(err))
	}
}

// fakeStream is the minimum grpc.ServerStream an interceptor touches.
type fakeStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f fakeStream) Context() context.Context { return f.ctx }

// The PIE superstep barrier is unary and exempt. Adding it to
// LongLivedStreams without teaching deadlineUnary to read that set would
// leave the exemption inert: the barrier would still be capped at
// MaxDeadline, and a run longer than 30 seconds would fail at the barrier
// rather than at anything the caller asked for.
func TestUnaryExemptsThePieBarrier(t *testing.T) {
	in := deadlineUnary()
	called := false
	// No deadline at all: the strongest form of the exemption, and what a
	// caller driving a long run without its own timeout looks like.
	_, err := in(context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: PieAwaitReleaseMethod},
		func(ctx context.Context, req any) (any, error) {
			called = true
			if _, ok := ctx.Deadline(); ok {
				t.Error("the barrier's context was given a deadline; the exemption did not apply")
			}
			return nil, nil
		})
	if err != nil {
		t.Fatalf("the PIE barrier was rejected for having no deadline: %v", err)
	}
	if !called {
		t.Error("handler was not invoked")
	}
}

// Report is not exempt: it records a snapshot and returns, so it is held to
// the same rule as every other unary call.
func TestUnaryDoesNotExemptPieReport(t *testing.T) {
	in := deadlineUnary()
	_, err := in(context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: "/triegraph.pie.v1.Pie/Report"}, okHandler)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v (code %s), want InvalidArgument", err, status.Code(err))
	}
}

// Collect is a stream and is deliberately NOT exempt. It transfers a
// bounded, already-computed result, so a collect that hangs must fail rather
// than hold a server goroutine open for as long as the client keeps the
// connection. AwaitRelease is the opposite case and is exempt; the two sit
// next to each other in the same service precisely so this distinction has to
// be made on purpose.
func TestStreamDoesNotExemptPieCollect(t *testing.T) {
	in := deadlineStream()
	err := in(nil, fakeStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: Pie_Collect_FullMethodName},
		func(srv any, ss grpc.ServerStream) error { return nil })
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("err = %v (code %s), want InvalidArgument", err, status.Code(err))
	}
}

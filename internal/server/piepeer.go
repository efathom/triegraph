package server

import (
	"context"

	"google.golang.org/grpc"

	"triegraph/internal/rpc"
)

// PiePeer is the subset of rpc.PieClient a FRAGMENT needs: send a boundary
// batch, report to the barrier, wait for the release. It deliberately omits
// the run lifecycle, which only a coordinator calls.
//
// It exists so the coordinator's own fragments can reach the coordinator's
// own barrier without a connection to itself. rpc.Registry refuses to dial
// self on purpose (a node routing its own traffic through the network is a
// bug, not a topology), so a fragment co-located with the coordinator has no
// client at all — and every real run has at least one, because the
// coordinator is a node like any other.
//
// Narrowing the interface is what makes the in-process implementation honest.
// Satisfying the whole of rpc.PieClient would mean writing a Collect that
// returns a stream nobody can consume, or one that always errors: a method
// that exists only to satisfy a type, waiting for someone to call it.
type PiePeer interface {
	Deliver(ctx context.Context, in *rpc.DeliverRequest, opts ...grpc.CallOption) (*rpc.DeliverResponse, error)
	Report(ctx context.Context, in *rpc.ReportRequest, opts ...grpc.CallOption) (*rpc.ReportResponse, error)
	AwaitRelease(ctx context.Context, in *rpc.ReleaseRequest, opts ...grpc.CallOption) (*rpc.ReleaseResponse, error)
}

// rpc.PieClient is the network implementation.
var _ PiePeer = (rpc.PieClient)(nil)

// localPiePeer routes a fragment's traffic to a service in this process by
// calling it, with no serialization and no socket.
//
// The opts are dropped, and that is correct rather than lazy: every
// grpc.CallOption describes something about a wire call — a deadline
// propagated in metadata, a codec, a max frame size — and none of them has a
// meaning when the callee is a function in the same process. The context,
// which is the one thing that does carry across, is passed through.
type localPiePeer struct{ svc *PieService }

var _ PiePeer = (*localPiePeer)(nil)

func (l *localPiePeer) Deliver(ctx context.Context, in *rpc.DeliverRequest,
	_ ...grpc.CallOption) (*rpc.DeliverResponse, error) {
	return l.svc.Deliver(ctx, in)
}

func (l *localPiePeer) Report(ctx context.Context, in *rpc.ReportRequest,
	_ ...grpc.CallOption) (*rpc.ReportResponse, error) {
	return l.svc.Report(ctx, in)
}

func (l *localPiePeer) AwaitRelease(ctx context.Context, in *rpc.ReleaseRequest,
	_ ...grpc.CallOption) (*rpc.ReleaseResponse, error) {
	return l.svc.AwaitRelease(ctx, in)
}

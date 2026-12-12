package rpc

import (
	"context"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ReadGateReason is the ErrorInfo reason a read-gate timeout carries
// across the wire: the structured mark that lets the calling node turn the
// status back into ErrReadGateTimeout, rather than matching its text.
const ReadGateReason = "READ_GATE_TIMEOUT"

// readGateStatus is a read-gate timeout as the serving node sends it:
// DeadlineExceeded, with an ErrorInfo detail naming ReadGateReason.
func readGateStatus(msg string) error {
	st := status.New(codes.DeadlineExceeded, msg)
	if d, err := st.WithDetails(&errdetails.ErrorInfo{Reason: ReadGateReason, Domain: "triegraph"}); err == nil {
		st = d
	}
	return st.Err()
}

// FromWire restores the sentinel a status error from a peer stands for:
// a read-gate timeout becomes an error matching ErrReadGateTimeout that
// keeps its status (status.Code still sees DeadlineExceeded). Anything
// else is returned unchanged. DialOptions applies it to every call.
func FromWire(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == ReadGateReason {
			return &readGateError{err: err, st: st}
		}
	}
	return err
}

// readGateError is a peer's read-gate timeout: ErrReadGateTimeout, and
// the status it arrived as.
type readGateError struct {
	err error
	st  *status.Status
}

func (e *readGateError) Error() string              { return e.err.Error() }
func (e *readGateError) Unwrap() []error            { return []error{ErrReadGateTimeout, e.err} }
func (e *readGateError) GRPCStatus() *status.Status { return e.st }

func fromWireUnary() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return FromWire(invoker(ctx, method, req, reply, cc, opts...))
	}
}

func fromWireStream() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
		method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		s, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, FromWire(err)
		}
		return fromWireClientStream{s}, nil
	}
}

// fromWireClientStream decodes the status a stream ends with.
type fromWireClientStream struct{ grpc.ClientStream }

func (s fromWireClientStream) RecvMsg(m any) error { return FromWire(s.ClientStream.RecvMsg(m)) }

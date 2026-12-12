package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A read-gate timeout on the serving node reaches the caller as an error
// matching ErrReadGateTimeout -- carried by a status detail, not by its
// text -- and still a DeadlineExceeded status, for unary calls and for the
// cursor stream alike.
func TestAReadGateTimeoutCrossesTheWireAsItsSentinel(t *testing.T) {
	l := &settleLog{settleErr: fmt.Errorf("held back by a lock: %w", context.DeadlineExceeded)}
	srv := grpc.NewServer(ServerOptions()...)
	RegisterExpansionServer(srv, NewExpansionService(l))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), append(DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cl := NewExpansionClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	check := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, ErrReadGateTimeout) {
			t.Errorf("%s: %v does not match ErrReadGateTimeout", name, err)
		}
		if code := status.Code(err); code != codes.DeadlineExceeded {
			t.Errorf("%s: code %v, want DeadlineExceeded", name, code)
		}
	}
	_, err = cl.ScanLabel(ctx, &ScanLabelRequest{Pid: 2, Label: 3, ReadTs: 40})
	check("ScanLabel", err)

	stream, err := cl.Expand(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&ExpandRequest{Req: &ExpandRequest_Open{
		Open: &OpenCursor{Pid: 2, Vid: 1, Out: true, Etypes: []uint32{1}, ReadTs: 40}}}); err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	check("Expand", err)

	// Any other failure is left as it was.
	l.settleErr = errors.New("no quorum")
	_, err = cl.ScanLabel(ctx, &ScanLabelRequest{Pid: 2, Label: 3, ReadTs: 40})
	if errors.Is(err, ErrReadGateTimeout) || status.Code(err) != codes.Unavailable {
		t.Errorf("a failed settle: %v, want Unavailable and no read-gate mark", err)
	}
}

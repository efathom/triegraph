package rpc

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"triegraph/internal/obs"
)

const (
	// MaxMessageBytes is the gRPC frame cap from spec §11.4. It applies in
	// both directions and on both sides: a cap only the client honours is a
	// cap an unpatched client ignores.
	MaxMessageBytes = 32 << 20

	// MaxDeadline bounds how long any single RPC may run. A caller asking
	// for longer is capped rather than refused — the request is legitimate,
	// the open-ended resource hold is not.
	MaxDeadline = 30 * time.Second

	// RaftStreamMethod is the peer-to-peer raft stream. It lives as long as
	// the connection between two nodes.
	RaftStreamMethod = "/triegraph.rpc.v1.RaftTransport/Stream"

	// ExpandStreamMethod is a remote cursor's conversation with the
	// partition that owns its vertex. It lives as long as the cursor does,
	// which for a big traversal is the whole query.
	//
	// ExpandBatch is deliberately NOT here: it is unary and carries a
	// deadline like everything else. A batch that hangs must fail, and the
	// query above it must learn.
	ExpandStreamMethod = "/triegraph.expand.v1.Expansion/Expand"
)

// LongLivedStreams are exempt from the deadline rule. Keeping this an
// explicit, named set is the point: a stream gets in by someone deciding it
// belongs, not by a caller forgetting to set a timeout.
var LongLivedStreams = map[string]bool{
	RaftStreamMethod:   true,
	ExpandStreamMethod: true,
}

// ServerOptions is the whole server-side policy: deadline enforcement, trace
// propagation, metrics, and the message caps.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.MaxSendMsgSize(MaxMessageBytes),
		grpc.ChainUnaryInterceptor(traceUnary(), deadlineUnary(), metricsUnary()),
		grpc.ChainStreamInterceptor(traceStream(), deadlineStream(), metricsStream()),
	}
}

// DialOptions mirrors ServerOptions on the client side.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxMessageBytes),
			grpc.MaxCallSendMsgSize(MaxMessageBytes),
		),
		grpc.WithChainUnaryInterceptor(injectTraceUnary()),
		grpc.WithChainStreamInterceptor(injectTraceStream()),
	}
}

// --- deadlines (spec §11.4) --------------------------------------------

func deadlineUnary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		h grpc.UnaryHandler) (any, error) {
		ctx, cancel, err := enforceDeadline(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		defer cancel()
		return h(ctx, req)
	}
}

func deadlineStream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo,
		h grpc.StreamHandler) error {
		if LongLivedStreams[info.FullMethod] {
			return h(srv, ss)
		}
		ctx, cancel, err := enforceDeadline(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		defer cancel()
		return h(srv, wrappedStream{ServerStream: ss, ctx: ctx})
	}
}

// enforceDeadline refuses a context with no deadline and caps one that is
// too far out. The returned cancel is always safe to call.
func enforceDeadline(ctx context.Context, method string) (context.Context, context.CancelFunc, error) {
	dl, ok := ctx.Deadline()
	if !ok {
		return nil, nil, status.Errorf(codes.InvalidArgument,
			"rpc: %s was called without a deadline; every RPC must carry one (spec §11.4)",
			method)
	}
	if time.Until(dl) > MaxDeadline {
		ctx, cancel := context.WithTimeout(ctx, MaxDeadline)
		return ctx, cancel, nil
	}
	return ctx, func() {}, nil
}

// wrappedStream replaces the context a handler sees. grpc.ServerStream has
// no setter, so the only way to hand a handler a different context is to
// wrap the stream.
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w wrappedStream) Context() context.Context { return w.ctx }

// --- tracing ------------------------------------------------------------

// metadataCarrier adapts gRPC metadata to OTel's propagation interface.
type metadataCarrier metadata.MD

func (c metadataCarrier) Get(k string) string {
	if v := metadata.MD(c).Get(k); len(v) > 0 {
		return v[0]
	}
	return ""
}
func (c metadataCarrier) Set(k, v string) { metadata.MD(c).Set(k, v) }
func (c metadataCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

var _ propagation.TextMapCarrier = metadataCarrier{}

func extract(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, metadataCarrier(md))
}

func traceUnary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo,
		h grpc.UnaryHandler) (any, error) {
		return h(extract(ctx), req)
	}
}

func traceStream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo,
		h grpc.StreamHandler) error {
		return h(srv, wrappedStream{ServerStream: ss, ctx: extract(ss.Context())})
	}
}

func inject(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	otel.GetTextMapPropagator().Inject(ctx, metadataCarrier(md))
	return metadata.NewOutgoingContext(ctx, md)
}

func injectTraceUnary() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(inject(ctx), method, req, reply, cc, opts...)
	}
}

func injectTraceStream() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
		method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(inject(ctx), desc, cc, method, opts...)
	}
}

// --- metrics ------------------------------------------------------------

func metricsUnary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		h grpc.UnaryHandler) (any, error) {
		obs.RPCInFlight.WithLabelValues(info.FullMethod).Inc()
		defer obs.RPCInFlight.WithLabelValues(info.FullMethod).Dec()
		start := time.Now()
		resp, err := h(ctx, req)
		obs.RPCDuration.WithLabelValues(info.FullMethod, status.Code(err).String()).
			Observe(time.Since(start).Seconds())
		return resp, err
	}
}

func metricsStream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo,
		h grpc.StreamHandler) error {
		obs.RPCInFlight.WithLabelValues(info.FullMethod).Inc()
		defer obs.RPCInFlight.WithLabelValues(info.FullMethod).Dec()
		start := time.Now()
		err := h(srv, ss)
		obs.RPCDuration.WithLabelValues(info.FullMethod, status.Code(err).String()).
			Observe(time.Since(start).Seconds())
		return err
	}
}

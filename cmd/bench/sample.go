package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
	"triegraph/internal/server"
)

// benchLocal serves the single-node bench's partition to the sampling
// service straight from its Node: no cluster, no PD.
type benchLocal struct{ n *server.Node }

func (b benchLocal) Hosted() []uint32                 { return []uint32{b.n.PID()} }
func (b benchLocal) Range(uint32) (kv.VIDRange, bool) { return kv.VIDRange{}, false }
func (b benchLocal) Hosts(pid uint32) bool            { return pid == b.n.PID() }
func (b benchLocal) Open(_ context.Context, pid uint32, etypes []uint16) (sampling.LocalSampler, uint64, error) {
	if pid != b.n.PID() {
		return nil, 0, fmt.Errorf("partition %d is not this node's", pid)
	}
	s, _, err := b.n.OpenSampler(etypes, 4096)
	if err != nil {
		return nil, 0, err
	}
	return s, b.n.SnapshotTS(), nil
}

// benchRouter sends everything to the one partition.
type benchRouter struct{ pid uint32 }

func (r benchRouter) Route(context.Context, uint64) (uint32, error) { return r.pid, nil }
func (r benchRouter) Serve(context.Context, uint32) (uint64, error) { return 1, nil }
func (r benchRouter) Invalidate()                                   {}
func (r benchRouter) Partitions(context.Context) ([]sampling.PartitionInfo, error) {
	return []sampling.PartitionInfo{{ID: r.pid, Range: kv.VIDRange{Hi: ^uint64(0)}}}, nil
}

// sample is the NFR-7 measurement (design 2026-09-12): mini-batches of
// GraphSAGE-style neighbour samples through the real service over a
// loopback gRPC listener, the path a trainer takes, reporting sampled
// edges per second and mini-batch latency.
func sample(args []string) int {
	fs := flag.NewFlagSet("sample", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (empty = in-memory)")
	seeds := fs.Int("seeds", 1024, "seeds per mini-batch")
	fanoutFlag := fs.String("fanout", "25,10", "per-hop fan-out")
	rounds := fs.Int("rounds", 50, "mini-batches to time")
	label := fs.String("label", "Person", "label to seed from")
	etype := fs.String("type", "", "edge type to sample (empty = every type)")
	policy := fs.String("policy", "uniform", "uniform | ppr")
	cpuprofile := fs.String("cpuprofile", "", "write a CPU profile of the rounds here")
	direct := fs.Bool("direct", false, "call the service in-process, no gRPC: the server's own cost, without the loopback transport")
	_ = fs.Parse(args)
	fanout, err := parseFanout(*fanoutFlag)
	if err != nil {
		log.Printf("--fanout: %v", err)
		return 2
	}
	pol := rpc.Policy_UNIFORM
	switch *policy {
	case "uniform":
	case "ppr":
		pol = rpc.Policy_PPR_BIASED
	default:
		log.Printf("--policy must be uniform or ppr")
		return 2
	}

	n, err := openForRead(*data)
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() { _ = n.Close() }()
	lid, err := n.Catalog().EnsureLabel(*label)
	if err != nil {
		log.Printf("label %s: %v", *label, err)
		return 1
	}
	var etypes []uint32
	if *etype != "" {
		eid, err := n.Catalog().EnsureEdgeType(*etype)
		if err != nil {
			log.Printf("edge type %s: %v", *etype, err)
			return 1
		}
		etypes = []uint32{uint32(eid)}
	}
	all, err := sampleSeeds(n, lid, *seeds**rounds)
	if err != nil || len(all) == 0 {
		log.Printf("sampling seeds: %v (%d found)", err, len(all))
		return 1
	}

	svc := sampling.NewService(sampling.Options{Self: 1})
	svc.Bind(sampling.Binding{Local: benchLocal{n}, Router: benchRouter{n.PID()}})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Printf("listen: %v", err)
		return 1
	}
	g := grpc.NewServer(rpc.ServerOptions()...)
	svc.Register(g)
	go func() { _ = g.Serve(lis) }()
	defer g.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), append(rpc.DialOptions(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		log.Printf("dial: %v", err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	cl := rpc.NewSamplingClient(conn)
	if *direct {
		cl = directClient{svc}
	}

	// The walk table build that follows a snapshot rebuild runs in the
	// background and would otherwise share the cores with the rounds; a
	// serving node pays it once per refresh, not per mini-batch.
	if err := waitWalkTables(n); err != nil {
		log.Printf("walk tables: %v", err)
		return 1
	}
	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			log.Printf("create profile: %v", err)
			return 1
		}
		defer func() { _ = f.Close() }()
		if err := pprof.StartCPUProfile(f); err != nil {
			log.Printf("start profile: %v", err)
			return 1
		}
		defer pprof.StopCPUProfile()
	}

	// One warm-up round: the first request pays for the sampler's run
	// materialisation, which a trainer pays once.
	if _, _, err := oneBatch(cl, all[:min(*seeds, len(all))], fanout, etypes, pol, 1); err != nil {
		log.Printf("warm-up: %v", err)
		return 1
	}
	var times []time.Duration
	var edges, bytes int64
	start := time.Now()
	for r := 0; r < *rounds; r++ {
		lo := (r * *seeds) % len(all)
		hi := min(lo+*seeds, len(all))
		t0 := time.Now()
		e, b, err := oneBatch(cl, all[lo:hi], fanout, etypes, pol, uint64(r+2))
		if err != nil {
			log.Printf("round %d: %v", r, err)
			return 1
		}
		times = append(times, time.Since(t0))
		edges += e
		bytes += b
	}
	elapsed := time.Since(start)
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	path := "loopback gRPC"
	if *direct {
		path = "in-process, no transport"
	}
	fmt.Printf("policy %s, %d rounds of %d seeds x %v over %s (%s)\n", *policy, *rounds, *seeds, fanout,
		elapsed.Round(time.Millisecond), path)
	fmt.Printf("sampled edges/s   %s   (%d edges)\n", commas(int64(float64(edges)/elapsed.Seconds())), edges)
	fmt.Printf("mini-batch p50    %v   p95 %v   p99 %v   (target p99 < 10ms local)\n",
		pct(times, 0.50), pct(times, 0.95), pct(times, 0.99))
	fmt.Printf("block bytes/s     %s\n", commas(int64(float64(bytes)/elapsed.Seconds())))
	return 0
}

// oneBatch runs one SampleNeighbors and counts what came back.
func oneBatch(cl rpc.SamplingClient, seeds []uint64, fanout []uint32, etypes []uint32, pol rpc.Policy, seed uint64) (edges, bytes int64, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	stream, err := cl.SampleNeighbors(ctx, &rpc.SampleRequest{
		Seeds: seeds, Fanout: fanout, Etypes: etypes, Policy: pol, Seed: seed, WithReplacement: true,
	})
	if err != nil {
		return 0, 0, err
	}
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return edges, bytes, nil
		}
		if err != nil {
			return 0, 0, err
		}
		es, err := sampling.DecodeEdges(b.GetEdges())
		if err != nil {
			return 0, 0, err
		}
		edges += int64(len(es))
		bytes += int64(len(b.GetEdges()) + len(b.GetFrontier()))
	}
}

func parseFanout(s string) ([]uint32, error) {
	var out []uint32
	for _, part := range strings.Split(s, ",") {
		k, err := strconv.ParseUint(strings.TrimSpace(part), 10, 32)
		if err != nil || k == 0 {
			return nil, fmt.Errorf("%q is not a positive fan-out", part)
		}
		out = append(out, uint32(k))
	}
	return out, nil
}

// commas renders 1234567 as 1,234,567.
func commas(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	return b.String()
}

// directClient runs SampleNeighbors on the service without gRPC, so the
// server's own cost can be told apart from the loopback transport's. Only
// SampleNeighbors is implemented; the rest panic, being unused here.
type directClient struct{ svc *sampling.Service }

func (d directClient) SampleNeighbors(ctx context.Context, in *rpc.SampleRequest, _ ...grpc.CallOption) (rpc.Sampling_SampleNeighborsClient, error) {
	ch := make(chan *rpc.SampleBlock, 4)
	st := &directStream{ctx: ctx, ch: ch}
	go func() {
		st.err = d.svc.SampleNeighbors(in, st)
		close(ch)
	}()
	return st, nil
}

func (directClient) SampleHop(context.Context, *rpc.HopRequest, ...grpc.CallOption) (*rpc.HopResponse, error) {
	panic("not used by the bench")
}
func (directClient) GetFeatures(context.Context, *rpc.FeatureRequest, ...grpc.CallOption) (rpc.Sampling_GetFeaturesClient, error) {
	panic("not used by the bench")
}
func (directClient) SubscribeDeltas(context.Context, *rpc.DeltaSubscription, ...grpc.CallOption) (rpc.Sampling_SubscribeDeltasClient, error) {
	panic("not used by the bench")
}
func (directClient) RefreshSnapshot(context.Context, *rpc.RefreshRequest, ...grpc.CallOption) (*rpc.RefreshResponse, error) {
	panic("not used by the bench")
}

// directStream is both ends of the stream: the server Sends into the
// channel, the client Recvs from it. The embedded interfaces are nil and
// only satisfy the stream types; nothing in the bench calls through them.
type directStream struct {
	grpc.ServerStream
	ctx context.Context
	ch  chan *rpc.SampleBlock
	err error
}

func (s *directStream) Context() context.Context      { return s.ctx }
func (s *directStream) Send(b *rpc.SampleBlock) error { s.ch <- b; return nil }
func (s *directStream) Header() (metadata.MD, error)  { return nil, nil }
func (s *directStream) Trailer() metadata.MD          { return nil }
func (s *directStream) CloseSend() error              { return nil }
func (s *directStream) Recv() (*rpc.SampleBlock, error) {
	b, ok := <-s.ch
	if !ok {
		if s.err != nil {
			return nil, s.err
		}
		return nil, io.EOF
	}
	return b, nil
}

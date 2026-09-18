package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
	"triegraph/internal/server"
)

// w1Stats is the W1 loop's latency picture over one window.
type w1Stats struct {
	readP50, readP99, hopP50, hopP99 time.Duration
	reads, hops                      int
}

// samplerStats is what the stampede's clients saw.
type samplerStats struct {
	served, exhausted, failed int64
	edges                     int64
	firstFailure              string
}

// stampedeVerdict applies the gate: W1 within NFR-1/NFR-4 under load, and
// the quota's refusals the only sampler errors.
func stampedeVerdict(w1 w1Stats, s samplerStats) (bool, []string) {
	var why []string
	if w1.readP99 >= 5*time.Millisecond {
		why = append(why, fmt.Sprintf("point-read p99 %v >= 5ms (NFR-1)", w1.readP99))
	}
	if w1.hopP99 >= 50*time.Millisecond {
		why = append(why, fmt.Sprintf("2-hop p99 %v >= 50ms (NFR-4)", w1.hopP99))
	}
	if s.failed > 0 {
		why = append(why, fmt.Sprintf("%d sampler requests failed with something other than RESOURCE_EXHAUSTED: %s", s.failed, s.firstFailure))
	}
	if s.served == 0 {
		why = append(why, "no sampler request was served")
	}
	return len(why) == 0, why
}

// stampede is the M4 exit gate's third leg: W1 traffic under a sampling
// stampede of factor × the node's draw quota, in one process.
func stampede(args []string) int {
	fs := flag.NewFlagSet("stampede", flag.ExitOnError)
	data := fs.String("data", "", "storage directory (required)")
	factor := fs.Float64("factor", 10, "oversubscription: concurrent sampler demand as a multiple of MaxDraws")
	duration := fs.Duration("duration", 60*time.Second, "stampede window")
	warmup := fs.Duration("warmup", 20*time.Second, "W1-only baseline window")
	label := fs.String("label", "Product", "label to seed from")
	etype := fs.String("type", "CO_PURCHASED", "edge type")
	seedsPer := fs.Int("seeds", 1024, "seeds per sampler mini-batch")
	fanoutFlag := fs.String("fanout", "25,10", "sampler fan-out")
	_ = fs.Parse(args)
	if *data == "" {
		log.Print("--data is required")
		return 2
	}
	fanout, err := parseFanout(*fanoutFlag)
	if err != nil {
		log.Printf("--fanout: %v", err)
		return 2
	}
	n, err := openForRead(*data)
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer func() { _ = n.Close() }()
	cat := n.Catalog()
	lid, err := cat.EnsureLabel(*label)
	if err != nil {
		log.Printf("label: %v", err)
		return 1
	}
	eid, err := cat.EnsureEdgeType(*etype)
	if err != nil {
		log.Printf("edge type: %v", err)
		return 1
	}
	// Every property the label carries, from the catalog rather than the
	// LDBC table: Product is not in it.
	var props []uint16
	for _, name := range []string{"emb", "label"} {
		if id, ok := cat.PropID(name); ok {
			props = append(props, id)
		}
	}
	if len(props) == 0 {
		p, err := propIDs(cat, *label)
		if err != nil {
			log.Printf("properties: %v", err)
			return 1
		}
		props = p
	}
	seeds, err := sampleSeeds(n, lid, 4096)
	if err != nil || len(seeds) == 0 {
		log.Printf("seeds: %v (%d)", err, len(seeds))
		return 1
	}
	for wait := time.Now(); n.WalkTables() == 0 && time.Since(wait) < 2*time.Minute; {
		time.Sleep(50 * time.Millisecond)
	}

	// The sampling service on loopback, default quota.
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

	// Baseline: W1 alone.
	base := runW1(n, seeds, props, eid, *warmup, nil)
	fmt.Printf("W1 alone (%s):     point read p50 %v p99 %v   2-hop p50 %v p99 %v\n",
		warmup.Round(time.Second), base.readP50, base.readP99, base.hopP50, base.hopP99)

	// Stampede: G goroutines each offering one mini-batch's cost, back to
	// back, for the window.
	perBatch := int64(*seedsPer)
	for _, k := range fanout {
		perBatch *= int64(k)
	}
	goroutines := int((*factor*float64(sampling.DefaultMaxDraws) + float64(perBatch) - 1) / float64(perBatch))
	stop := make(chan struct{})
	var stats samplerStats
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for round := 0; ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				lo := (i*(*seedsPer) + round) % len(seeds)
				batch := make([]uint64, 0, *seedsPer)
				for j := 0; j < *seedsPer; j++ {
					batch = append(batch, seeds[(lo+j)%len(seeds)])
				}
				edges, err := oneBatchTimeout(cl, batch, fanout, []uint32{uint32(eid)}, 30*time.Second)
				switch {
				case err == nil:
					atomic.AddInt64(&stats.served, 1)
					atomic.AddInt64(&stats.edges, edges)
				case status.Code(err) == codes.ResourceExhausted:
					atomic.AddInt64(&stats.exhausted, 1)
				default:
					if atomic.AddInt64(&stats.failed, 1) == 1 {
						mu.Lock()
						stats.firstFailure = err.Error()
						mu.Unlock()
					}
				}
			}
		}(i)
	}
	under := runW1(n, seeds, props, eid, *duration, stop)
	close(stop)
	wg.Wait()

	fmt.Printf("W1 under stampede: point read p50 %v p99 %v   2-hop p50 %v p99 %v   (%d reads, %d hops)\n",
		under.readP50, under.readP99, under.hopP50, under.hopP99, under.reads, under.hops)
	fmt.Printf("stampede: %d goroutines x %s seeds x %v (%.0fx the 4M-draw quota) for %s\n",
		goroutines, commas(int64(*seedsPer)), fanout, *factor, duration.Round(time.Second))
	fmt.Printf("sampler:  served %s   exhausted %s   failed %s   edges/s %s\n",
		commas(stats.served), commas(stats.exhausted), commas(stats.failed),
		commas(int64(float64(stats.edges)/duration.Seconds())))
	pass, why := stampedeVerdict(under, stats)
	if pass {
		fmt.Println("verdict: PASS (NFR-1 p99 < 5ms, NFR-4 p99 < 50ms under stampede; only quota refusals)")
		return 0
	}
	fmt.Println("verdict: FAIL")
	for _, w := range why {
		fmt.Println("  -", w)
	}
	return 1
}

// runW1 alternates point reads and 2-hop expansions over seeds for window
// (or until stop closes, whichever is first) on this goroutine.
func runW1(n *server.Node, seeds []uint64, props []uint16, eid uint16, window time.Duration, stop <-chan struct{}) w1Stats {
	var reads, hops []time.Duration
	deadline := time.Now().Add(window)
	for i := 0; time.Now().Before(deadline); i++ {
		select {
		case <-stop:
			deadline = time.Now()
		default:
		}
		vid := seeds[i%len(seeds)]
		t0 := time.Now()
		if _, err := readVertex(n, vid, props); err != nil {
			log.Printf("point read of %d: %v", vid, err)
		}
		reads = append(reads, time.Since(t0))
		t0 = time.Now()
		if _, err := expand2(n, vid, eid, 1000); err != nil {
			log.Printf("expansion from %d: %v", vid, err)
		}
		hops = append(hops, time.Since(t0))
	}
	sort.Slice(reads, func(i, j int) bool { return reads[i] < reads[j] })
	sort.Slice(hops, func(i, j int) bool { return hops[i] < hops[j] })
	return w1Stats{
		readP50: pct(reads, 0.5), readP99: pct(reads, 0.99),
		hopP50: pct(hops, 0.5), hopP99: pct(hops, 0.99),
		reads: len(reads), hops: len(hops),
	}
}

// oneBatchTimeout is oneBatch with an explicit deadline; it counts edges.
func oneBatchTimeout(cl rpc.SamplingClient, seeds []uint64, fanout, etypes []uint32, timeout time.Duration) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stream, err := cl.SampleNeighbors(ctx, &rpc.SampleRequest{
		Seeds: seeds, Fanout: fanout, Etypes: etypes, WithReplacement: true,
	})
	if err != nil {
		return 0, err
	}
	var edges int64
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return edges, nil
		}
		if err != nil {
			return 0, err
		}
		es, err := sampling.DecodeEdges(b.GetEdges())
		if err != nil {
			return 0, err
		}
		edges += int64(len(es))
	}
}

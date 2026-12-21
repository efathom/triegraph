// Command triegraphd is the unified server binary (spec §3.1, plan §9.3).
//
// Three shapes today. `--role=pd` runs a Placement Driver replica.
// `--role=storage` with `--cluster-config` runs a Raft member, and — given
// `--pd` — a Bolt surface that queries the whole cluster. `--role=storage`
// without a cluster config runs the single-node engine of M1.
// `--role=coordinator` and `--role=learner` are not implemented.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"triegraph/internal/bolt"
	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/obs"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
	"triegraph/internal/sampling"
	"triegraph/internal/server"

	"google.golang.org/grpc"
)

// The admin surface binds to loopback by default. It carries no
// authentication, so exposing it on every interface hands /metrics — and,
// when enabled, the pprof handlers — to anything that can route to the
// node. Operators opt into a wider bind explicitly.
const defaultHTTPAddr = "127.0.0.1:8080"

// shutdownGrace bounds the graceful shutdown. Passing context.Background()
// to Shutdown lets a single wedged connection hang the process forever.
const shutdownGrace = 10 * time.Second

// main is a thin wrapper: the work lives in run() so that every deferred
// close actually runs. os.Exit skips defers, so calling it from the middle
// of the real function would leave Badger without a clean shutdown on every
// SIGTERM — and every restart would then take the value-log recovery path.
func main() { os.Exit(run()) }

func run() int {
	httpAddr := flag.String("http", defaultHTTPAddr,
		"HTTP metrics/admin address (defaults to loopback; this surface is unauthenticated)")
	enablePprof := flag.Bool("pprof", false,
		"serve /debug/pprof/ on the admin address (profiling handlers are an attack surface)")
	role := flag.String("role", "storage", "pd|coordinator|storage|learner")
	boltAddr := flag.String("bolt", "127.0.0.1:7687", "Bolt listen address")
	dataDir := flag.String("data", "", "storage directory (empty = in-memory)")
	clusterCfg := flag.String("cluster-config", "",
		"cluster topology JSON; starts this node as a Raft member")
	batchExpand := flag.Bool("expand-batched", true,
		"batch cross-partition expansion (spec §8.6). Off falls back to a "+
			"round trip per remote vertex: equivalent, much slower, and the "+
			"escape hatch if the batched operator is ever suspected")
	pdConfig := flag.String("pd-config", "", "PD topology JSON (use with --role=pd)")
	pdAddrs := flag.String("pd", "",
		"comma-separated PD addresses this store reports to, as `id=host:port` "+
			"(bare addresses are numbered from 1 in the order given, which is "+
			"only right if that order matches the PD node ids)")
	deltaRingBytes := flag.Int("delta-ring-bytes", 0,
		"bytes each hosted partition's change ring may hold (0 = 64 MiB); "+
			"memory use is this times the hosted partitions, worst case")
	forceRetire := flag.Uint64("force-retire-store", 0,
		"DANGEROUS: retire this store id at PD (named by --pd) for good, even while it still holds "+
			"replicas, then exit. For a store that will never come back; see docs/repair-and-rebalance.md")
	forceRetireLive := flag.Bool("force-retire-live", false,
		"with --force-retire-store: retire the store even though PD sees it as up or disconnected")
	flag.Parse()

	if *forceRetire != 0 {
		return runForceRetire(*pdAddrs, *forceRetire, *forceRetireLive)
	}

	shutdown := obs.InitTracer("triegraphd")
	obs.MustRegister()

	// Only the pd and storage roles exist. Others log a clear "not
	// implemented" and exit non-zero rather than silently doing nothing.
	//
	// The Bolt surface has NO authentication in M1: HELLO is accepted
	// without credentials and MERGE writes are reachable. That is why the
	// default bind is loopback; exposing it more widely needs the mTLS and
	// RBAC work of M5.
	if *role == "pd" {
		if *pdConfig == "" {
			log.Printf("triegraphd: --role=pd requires --pd-config")
			return 2
		}
		return runPD(*pdConfig, *httpAddr, *enablePprof)
	}

	if *role != "storage" {
		log.Printf("triegraphd: role %q is not implemented (only --role=pd and --role=storage)", *role)
		return 2
	}

	if *clusterCfg != "" {
		return runCluster(clusterOptions{
			cfgPath:   *clusterCfg,
			pdList:    *pdAddrs,
			httpAddr:  *httpAddr,
			boltAddr:  *boltAddr,
			pprof:     *enablePprof,
			batched:   *batchExpand,
			ringBytes: *deltaRingBytes,
		})
	}

	// One partition is its own timestamp source, so a new directory (and
	// an in-memory store) is managed and takes Cypher write transactions;
	// an existing directory keeps the mode it was created in.
	inMemory := *dataDir == ""
	managed, err := kv.ResolveMode(*dataDir, inMemory, nil, cluster.StoreMode(true))
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 1
	}
	node, err := server.Open(server.Options{Dir: *dataDir, PID: 1, InMemory: inMemory, Managed: managed})
	if err != nil {
		log.Printf("triegraphd: open node: %v", err)
		return 1
	}
	defer func() {
		if err := node.Close(); err != nil {
			log.Printf("triegraphd: close node: %v", err)
		}
	}()

	bsrv := bolt.NewServer(*boltAddr, node)
	if err := bsrv.Listen(); err != nil {
		log.Printf("triegraphd: bolt listen: %v", err)
		return 1
	}

	mux := obs.MetricsMux(obs.MuxOptions{Pprof: *enablePprof})
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// Single-node mode returns through run(), not serveUntilSignal, so it
	// starts its own GC poller (cluster/PD modes get theirs there).
	stopGC := obs.StartGCPoller(5 * time.Second)
	defer stopGC()

	srv := &http.Server{
		Addr:    *httpAddr,
		Handler: mux,
		// Without a header timeout a client can hold a connection open
		// indefinitely by dribbling headers (Slowloris).
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// ListenAndServe's error is delivered here rather than through
	// log.Fatalf: a Fatalf on this goroutine skips the tracer flush and the
	// server shutdown below.
	errc := make(chan error, 1)
	go func() {
		log.Printf("triegraphd: obs HTTP listening on %s (pprof=%v)", *httpAddr, *enablePprof)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
			return
		}
		errc <- nil
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		log.Printf("triegraphd: Bolt listening on %s", bsrv.Addr())
		if err := bsrv.Serve(ctx); err != nil {
			log.Printf("triegraphd: bolt serve: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)

	var exit int
	select {
	case <-stop:
	case err := <-errc:
		if err != nil {
			log.Printf("triegraphd: serve: %v", err)
			exit = 1
		}
	}

	// Cancel before shutting down: that closes the Bolt listener and every
	// live session, so a connected client cannot hold the process open.
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("triegraphd: shutdown: %v", err)
	}
	if err := shutdown(shutdownCtx); err != nil {
		log.Printf("triegraphd: tracer shutdown: %v", err)
	}
	return exit
}

// runForceRetire asks PD to retire store id at once, whatever it holds,
// and reports what that cost. See pd.Server.ForceRetireStore.
func runForceRetire(pdList string, id uint64, live bool) int {
	addrs, err := parsePDAddrs(pdList)
	if err != nil {
		log.Printf("triegraphd: --force-retire-store needs --pd: %v", err)
		return 2
	}
	c, err := pd.NewClient(addrs, pd.ClientOptions{})
	if err != nil {
		log.Printf("triegraphd: PD client: %v", err)
		return 2
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	held, err := c.ForceRetireStore(ctx, id, live)
	if err != nil {
		log.Printf("triegraphd: force-retire store %d: %v", id, err)
		return 1
	}
	if len(held) > 0 {
		log.Printf("triegraphd: store %d retired while still a replica of partitions %v; those replicas are lost", id, held)
	} else {
		log.Printf("triegraphd: store %d retired", id)
	}
	return 0
}

// clusterOptions is what runCluster needs. A struct rather than six
// positional parameters, four of which are strings — a caller that
// transposed httpAddr and boltAddr would compile cleanly and bind the
// query port to the admin address.
type clusterOptions struct {
	cfgPath  string
	pdList   string
	httpAddr string
	boltAddr string
	pprof    bool
	batched  bool
	// ringBytes bounds each partition's delta ring; 0 is the default.
	ringBytes int
}

// runCluster starts this node as a Raft member and blocks until signalled.
func runCluster(opts clusterOptions) int {
	cfg, err := cluster.LoadConfig(opts.cfgPath)
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 2
	}
	// The sampling service goes on the node's gRPC server, which starts
	// inside cluster.Open, so it is registered through the hook -- unbound,
	// answering UNAVAILABLE -- and bound below once the node and PD client
	// exist. Without PD it stays unbound: a hop cannot be routed.
	// --pd links the node to PD, a timestamp source: a new data directory
	// is managed by default (cluster.Config.ManagedStore).
	cfg.LinksPD = opts.pdList != ""
	samplingSvc := sampling.NewService(sampling.Options{Self: cfg.NodeID})
	cfg.RegisterServices = append(cfg.RegisterServices, func(g *grpc.Server, _ *cluster.Node) {
		samplingSvc.Register(g)
	})
	node, err := cluster.Open(cfg)
	if err != nil {
		log.Printf("triegraphd: open cluster node: %v", err)
		return 1
	}
	defer func() {
		if err := node.Close(); err != nil {
			log.Printf("triegraphd: close cluster node: %v", err)
		}
	}()

	hosted := make([]uint32, 0, len(cfg.Partitions))
	for pid := range cfg.Partitions {
		if cfg.Hosts(pid) {
			hosted = append(hosted, pid)
		}
	}
	sort.Slice(hosted, func(i, j int) bool { return hosted[i] < hosted[j] })
	log.Printf("triegraphd: node %d listening on %s (advertised as %s), hosting partitions %v",
		cfg.NodeID, cfg.Addr, cfg.Advertise(), hosted)

	// The Bolt surface needs PD. Not as a convenience — routing IS the
	// directory: without it nothing can say which partition owns a vertex,
	// and a query would answer from whichever partitions happen to be local
	// and present the result as complete. A short result set that looks
	// successful is the one failure this whole milestone is written against,
	// so the query port stays shut rather than serving one.
	if opts.pdList == "" {
		log.Printf("triegraphd: no --pd; serving Raft and the admin surface only " +
			"(the Bolt query surface needs PD's directory to route)")
		return serveUntilSignal(opts.httpAddr, opts.pprof)
	}

	// Up before anything that waits on PD: see admin.
	adm, err := startAdmin(opts.httpAddr, opts.pprof)
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 1
	}
	defer adm.shutdown()
	// One registration from here to shutdown: SIGTERM during bootstrap or
	// the link ends the wait promptly, and one during the setup between
	// the link and serving (or while serving) is the same clean shutdown.
	// Dropping it at any point would leave a gap where the signal kills
	// the process with the store open.
	sctx, sstop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer sstop()

	addrs, err := parsePDAddrs(opts.pdList)
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 2
	}
	c, err := pd.NewClient(addrs, pd.ClientOptions{})
	if err != nil {
		log.Printf("triegraphd: PD client: %v", err)
		return 2
	}
	defer func() { _ = c.Close() }()

	// Bootstrap from the static file, then heartbeat. Bootstrap is
	// idempotent, so a first boot and a restart are the same path — which
	// is what makes the static config a fallback rather than a parallel
	// system.
	bctx, bcancel := context.WithTimeout(sctx, 30*time.Second)
	if _, err := c.Bootstrap(bctx, bootstrapFromConfig(cfg)); err != nil {
		log.Printf("triegraphd: PD bootstrap: %v", err)
	}
	bcancel()
	// Linking waits for PD as long as it takes, with Raft running: the
	// node's replicas must not leave their partitions over PD's liveness.
	// SIGTERM still ends the wait, closing the node cleanly. A refused
	// link is a store whose existing names PD would read differently:
	// serving it would answer with rows under the wrong names, so the
	// daemon exits with the error naming them instead. Serving and Bolt
	// start only after the link.
	// /readyz stays 503 the whole time.
	err = node.StartPDLink(sctx, c, cfg.HeartbeatInterval)
	if sctx.Err() != nil {
		log.Printf("triegraphd: signalled while starting; shutting down")
		return 0
	}
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 1
	}
	log.Printf("triegraphd: reporting to PD at %v", addrs)

	serving := server.NewServing(node, c, server.ServingOptions{DeltaRingBytes: opts.ringBytes})
	defer serving.Close()
	// Peer lookup goes through the static registry: a node PD adds later
	// is not in it, and a hop routed there fails UNAVAILABLE until this
	// node is restarted with the new topology. Acceptable for M4.
	samplingSvc.Bind(sampling.Binding{
		Local: serving, Router: sampling.NewPDRouter(c, cfg.NodeID),
		Peer: func(id uint64) (rpc.SamplingClient, error) {
			p, err := node.Peers().Peer(id)
			if err != nil {
				return nil, err
			}
			return p.Sampling(), nil
		},
		Features: serving, Deltas: serving,
	})
	log.Printf("triegraphd: sampling service bound over partitions %v", hosted)

	dist, err := server.NewDistributed(node, c, server.DistributedOptions{Batched: opts.batched})
	if err != nil {
		log.Printf("triegraphd: distributed query engine: %v", err)
		return 1
	}
	bsrv := bolt.NewServer(opts.boltAddr, dist)
	if err := bsrv.Listen(); err != nil {
		log.Printf("triegraphd: bolt listen: %v", err)
		return 1
	}
	// Same warning as single-node mode, and it matters more here: this
	// listener can now read every partition in the cluster, not just the
	// one on this disk. HELLO is accepted without credentials, so the
	// default bind is loopback and widening it needs M5's mTLS and RBAC.
	log.Printf("triegraphd: Bolt listening on %s (UNAUTHENTICATED; batched expansion=%v)",
		bsrv.Addr(), opts.batched)

	if sctx.Err() != nil {
		// Signalled during setup: Bolt never serves.
		log.Printf("triegraphd: signalled while starting; shutting down")
		return 0
	}
	// PD refusing this store later (its id retired, say) has stopped its
	// groups already; the daemon then shuts down as on a signal, and exits
	// with an error, so a supervisor does not take it for a clean stop.
	rctx, rstop := context.WithCancel(sctx)
	defer rstop()
	go func() {
		select {
		case <-node.PDRefused():
			rstop()
		case <-rctx.Done():
		}
	}()
	code := adm.serveUntilSignal(rctx, bsrv)
	if err := node.PDRefusal(); err != nil {
		log.Printf("triegraphd: PD refused this store: %v", err)
		return 1
	}
	return code
}

// parsePDAddrs turns the --pd flag into the id-to-address map the client
// needs.
//
// Entries are `id=host:port`. Bare addresses are still accepted and numbered
// from 1 in the order given, because that is what every existing deployment
// passes — but they are only correct when the list happens to be in PD node
// id order, and nothing checks that. A transposed list produced a client
// that worked and was permanently wrong about which node was the leader: it
// records the answering node under a neighbour's id, so the remembered
// leader is never the one tried first and every call pays an extra hop.
//
// Ids must be distinct and non-zero. Two addresses under one id would leave
// the client believing a PD it never contacted was reachable at the wrong
// place.
func parsePDAddrs(list string) (map[uint64]string, error) {
	addrs := map[uint64]string{}
	for i, raw := range strings.Split(list, ",") {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("--pd entry %d is empty", i+1)
		}
		id := uint64(i + 1)
		addr := entry
		if eq := strings.Index(entry, "="); eq >= 0 {
			parsed, err := strconv.ParseUint(strings.TrimSpace(entry[:eq]), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("--pd entry %q: node id: %w", entry, err)
			}
			id, addr = parsed, strings.TrimSpace(entry[eq+1:])
		}
		if id == 0 {
			return nil, fmt.Errorf("--pd entry %q: node id 0 is not valid", entry)
		}
		if addr == "" {
			return nil, fmt.Errorf("--pd entry %q names no address", entry)
		}
		if prev, dup := addrs[id]; dup {
			return nil, fmt.Errorf("--pd names node %d twice (%s and %s)", id, prev, addr)
		}
		addrs[id] = addr
	}
	if len(addrs) == 0 {
		return nil, errors.New("--pd names no PD addresses")
	}
	return addrs, nil
}

// bootstrapFromConfig turns the static topology into a bootstrap request.
// It seeds PD the first time; afterwards Bootstrap returns the directory PD
// already has and this is ignored.
func bootstrapFromConfig(cfg cluster.Config) *rpc.BootstrapRequest {
	req := &rpc.BootstrapRequest{}
	for id, addr := range cfg.Peers {
		// This node's own entry is the address others are to dial it at,
		// which its heartbeats report too (cluster.Config.AdvertiseAddr).
		if id == cfg.NodeID && cfg.AdvertiseAddr != "" {
			addr = cfg.AdvertiseAddr
		}
		req.Stores = append(req.Stores, &rpc.StorePb{Id: id, Addr: addr})
	}
	for pid, p := range cfg.Partitions {
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id: pid, Voters: append([]uint64(nil), p.Voters...),
		})
	}
	return req
}

// runPD starts this process as a Placement Driver replica.
func runPD(cfgPath, httpAddr string, pprof bool) int {
	cfg, err := pd.LoadConfig(cfgPath)
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 2
	}
	node, err := pd.Open(cfg)
	if err != nil {
		log.Printf("triegraphd: open PD: %v", err)
		return 1
	}
	defer func() {
		if err := node.Close(); err != nil {
			log.Printf("triegraphd: close PD: %v", err)
		}
	}()
	log.Printf("triegraphd: PD node %d listening on %s (peers %v)",
		cfg.NodeID, cfg.Addr, cfg.Peers)
	// Rebalancing is on unless the config says otherwise (replica_imbalance
	// 0); an operator reading the log should not have to know that.
	if cfg.Sizing.NoRebalance {
		log.Printf("triegraphd: PD replica rebalancing is off (replica_imbalance 0)")
	} else {
		imbalance, perStore, moves := cfg.Sizing.ReplicaImbalance, cfg.Sizing.MaxMovesPerStore, cfg.Sizing.MaxMoves
		if imbalance == 0 {
			imbalance = pd.DefaultReplicaImbalance
		}
		if perStore == 0 {
			perStore = pd.DefaultMaxMovesPerStore
		}
		if moves == 0 {
			moves = pd.DefaultMaxMoves
		}
		log.Printf("triegraphd: PD moves replicas when a store is over %.0f%% from the mean, "+
			"%d moves at a time per store and %d in all", imbalance*100, perStore, moves)
	}
	return serveUntilSignal(httpAddr, pprof)
}

// admin is the unauthenticated admin HTTP surface: /livez, /readyz,
// metrics and, if asked, pprof.
//
// It starts before anything that may wait -- PD bootstrap, linking to PD,
// which waits as long as PD is down -- so that liveness answers the whole
// time. A supervisor probing /livez would otherwise kill a node that is
// only waiting, taking its Raft replicas with it. Readiness is separate:
// /readyz is 503 until the node serves what it is for (linked, and Bolt
// listening where it has Bolt), so a load balancer can tell the two apart.
type admin struct {
	ln     net.Listener
	srv    *http.Server
	ready  atomic.Bool
	stopGC func()
}

// startAdmin binds httpAddr and serves the admin surface on it.
//
// Bound here, synchronously, and fatal if it cannot be. This used to be
// ListenAndServe on a goroutine with the error logged and ignored, which
// left a node that lost the bind race -- its own previous incarnation not
// yet torn down after a SIGKILL -- serving Raft and Bolt with no /livez,
// no metrics and no pprof, indistinguishable from the outside from one
// that hung. A node whose health surface cannot come up is not up.
func startAdmin(httpAddr string, pprof bool) (*admin, error) {
	a := &admin{}
	mux := obs.MetricsMux(obs.MuxOptions{Pprof: pprof})
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	ln, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return nil, fmt.Errorf("obs HTTP: %w", err)
	}
	a.ln = ln
	a.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		if err := a.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("triegraphd: obs HTTP: %v", err)
		}
	}()
	// The GC poller lives here rather than in run(): every daemon mode
	// (single-node, cluster member, PD) starts this surface, so every mode
	// emits GCPauseSeconds with no per-mode wiring.
	a.stopGC = obs.StartGCPoller(5 * time.Second)
	return a, nil
}

func (a *admin) addr() string { return a.ln.Addr().String() }

// setReady sets what /readyz answers: 200 when ready, 503 otherwise.
func (a *admin) setReady(ready bool) { a.ready.Store(ready) }

func (a *admin) shutdown() {
	a.ready.Store(false)
	a.stopGC()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	_ = a.srv.Shutdown(ctx)
}

// serveUntilSignal starts the admin surface and waits for SIGTERM: the
// modes with nothing to wait for before they are ready (PD, a cluster
// member with no --pd).
func serveUntilSignal(httpAddr string, pprof bool) int {
	a, err := startAdmin(httpAddr, pprof)
	if err != nil {
		log.Printf("triegraphd: %v", err)
		return 1
	}
	defer a.shutdown()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.serveUntilSignal(ctx, nil)
}

// serveUntilSignal serves bsrv (if any) alongside the running admin
// surface, marks the node ready, and blocks until ctx ends -- the signal
// context the caller registered at startup, so a SIGTERM at any moment
// from then on is a clean shutdown rather than the default kill. The
// caller shuts the admin surface down.
func (a *admin) serveUntilSignal(ctx context.Context, bsrv *bolt.Server) int {
	boltCtx, boltCancel := context.WithCancel(context.Background())
	defer boltCancel()
	if bsrv != nil {
		go func() {
			if err := bsrv.Serve(boltCtx); err != nil {
				log.Printf("triegraphd: bolt serve: %v", err)
			}
		}()
	}
	a.setReady(true)
	<-ctx.Done()
	// Not ready the moment the signal lands, before anything closes: a
	// load balancer polling /readyz stops sending work to a node that is
	// about to stop serving it.
	a.setReady(false)

	// Bolt goes first. Cancelling closes the listener and every live
	// session, so no query is still reading the store when the caller's
	// deferred node.Close runs — a query mid-flight against a closing
	// Badger instance is a panic, not an error.
	boltCancel()
	return 0
}

// Command triegraphd is the unified server binary (spec §3.1, plan §9.3).
//
// M0 status: serves the obs HTTP admin surface (/metrics, optionally
// /debug/pprof). Role startup (--role=pd|coordinator|storage|learner) lands
// with M1/M2.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"triegraph/internal/bolt"
	"triegraph/internal/obs"
	"triegraph/internal/server"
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
	flag.Parse()

	shutdown := obs.InitTracer("triegraphd")
	obs.MustRegister()

	// M1 serves only the storage role. Other roles log a clear "not
	// implemented" and exit non-zero rather than silently doing nothing.
	//
	// The Bolt surface has NO authentication in M1: HELLO is accepted
	// without credentials and MERGE writes are reachable. That is why the
	// default bind is loopback; exposing it more widely needs the mTLS and
	// RBAC work of M5.
	if *role != "storage" {
		log.Printf("triegraphd: role %q is not implemented in M1 (only --role=storage)", *role)
		return 2
	}

	node, err := server.Open(server.Options{Dir: *dataDir, PID: 1, InMemory: *dataDir == ""})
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

//go:build chaos

// Command worker is a triegraph cluster node that also drives the chaos
// harness's bank workload.
//
// One process, because there is no alternative: the distributed engine
// has no write transaction yet (Distributed.Run compiles without a
// Writer, so a MERGE or any other write clause is refused); and
// cluster.TxnRouter writes by calling Node.WriteTxn directly, and there is
// no RPC that does the same from outside. Until the cluster grows a write
// RPC, a transactional workload has to live inside a node.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/pd"
	"triegraph/internal/txn"
	"triegraph/test/chaos"
)

func main() {
	cfgPath := flag.String("cluster-config", "", "cluster topology JSON")
	pdList := flag.String("pd", "", "comma-separated PD addresses")
	oplog := flag.String("oplog", "", "where to append the operation log")
	snapshot := flag.String("snapshot", "", "where to write final balances on SIGTERM")
	httpAddr := flag.String("http", "127.0.0.1:0", "readiness address")
	pprof := flag.Bool("pprof", false, "serve /debug/pprof/ on the admin address")
	accounts := flag.Int("accounts", 64, "number of bank accounts")
	seed := flag.Int64("seed", 1, "workload seed")
	seedAccounts := flag.Bool("seed-accounts", false,
		"seed the account balances; exactly one worker should do this")
	noTransfers := flag.Bool("no-transfers", false,
		"seed (with --seed-accounts) and serve, but make no transfers")
	fillBytes := flag.Int("fill-bytes", 0,
		"with --seed-accounts, also write about this many bytes of rows PD can measure (chaos.Fill)")
	readyMarker := flag.String("ready-marker", "",
		"path the seeding worker creates, and the others wait for")
	flag.Parse()

	if err := run(cfg{
		path: *cfgPath, pdList: *pdList, oplog: *oplog, snapshot: *snapshot,
		httpAddr: *httpAddr, pprof: *pprof, accounts: *accounts, seed: *seed, doSeed: *seedAccounts,
		marker: *readyMarker, fill: *fillBytes, noTransfers: *noTransfers,
	}); err != nil {
		log.Printf("worker: %v", err)
		os.Exit(1)
	}
}

type cfg struct {
	path     string
	pdList   string
	oplog    string
	snapshot string
	httpAddr string
	pprof    bool
	accounts int
	seed     int64
	doSeed   bool
	marker   string
	fill     int
	// noTransfers keeps the node serving with no workload of its own.
	noTransfers bool
}

func run(c cfg) error {
	ccfg, err := cluster.LoadConfig(c.path)
	if err != nil {
		return err
	}
	// Linked to PD below, as triegraphd with --pd is: so the node keeps
	// replica records, and can take a replica PD orders onto it.
	ccfg.LinksPD = c.pdList != ""
	node, err := cluster.Open(ccfg)
	if err != nil {
		return err
	}
	defer func() { _ = node.Close() }()

	// Readiness, so the supervisor can wait rather than sleep.
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	if c.pprof {
		// Test-only surface: lets the harness read goroutine stacks off a
		// live node when the gate fails, instead of guessing from the logs.
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	// Bound synchronously and fatal if it cannot be, for the same reason
	// as the daemon's: a worker that lost the port to its own not-yet-dead
	// predecessor used to run on with no /livez, and the supervisor could
	// only report that it "never became ready".
	ln, err := net.Listen("tcp", c.httpAddr)
	if err != nil {
		return fmt.Errorf("readiness listener: %w", err)
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()

	addrs := map[uint64]string{}
	for i, a := range strings.Split(c.pdList, ",") {
		addrs[uint64(i+1)] = strings.TrimSpace(a)
	}
	pc, err := pd.NewClient(addrs, pd.ClientOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = pc.Close() }()
	// Heartbeat, so PD knows this store and its leaders, and so the
	// operators PD issues -- the nemesis's splits and merges among them --
	// reach the partition leader. Without this the gate's PD was a pure
	// timestamp oracle: nothing was ever split or merged under load, and
	// the directory never learned who led what.
	// Waits for PD as long as it takes (Raft keeps running meanwhile);
	// SIGTERM during the wait ends it, and there is no workload state to
	// snapshot yet.
	lctx, lstop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	err = node.StartPDLink(lctx, pc, ccfg.HeartbeatInterval)
	lstop()
	if err != nil {
		return err
	}

	l, resumeSeq, err := chaos.NewOpLog(c.oplog)
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }()

	coord := txn.NewCoordinator(pc, &cluster.TxnRouter{Node: node, PD: pc}, 10_000)

	// SIGTERM is the ONE graceful stop in this harness, and it exists to
	// produce a reading: two processes cannot open one Badger directory, so
	// the supervisor cannot read balances itself while a worker holds the
	// store. Every other stop is a SIGKILL.
	// SIGUSR1 stops the workload without stopping the node.
	//
	// The supervisor still quiesces the cluster before reading final
	// balances. Not for the read's sake — TxnRouter.Get takes a read barrier
	// now, so any replica answers correctly — but for the digest that
	// follows it: replicas can only be compared byte for byte once they have
	// stopped moving.
	quiesce := make(chan os.Signal, 1)
	signal.Notify(quiesce, syscall.SIGUSR1)
	stopped := make(chan struct{})
	go func() {
		<-quiesce
		log.Printf("worker %d: workload stopped", ccfg.NodeID)
		close(stopped)
	}()

	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	go func() {
		<-term
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := writeSnapshot(ctx, coord, c); err != nil {
			log.Printf("worker: snapshot: %v", err)
			os.Exit(1)
		}
		os.Exit(0)
	}()

	// A RESTARTED seeder must not seed again.
	//
	// --seed-accounts is a command-line flag, so the worker the nemesis
	// killed and restarted comes back still carrying it. Re-running the seed
	// sets all 128 balances back to their starting value in the MIDDLE of
	// the run: every transfer committed before that point is erased, and the
	// total afterwards is whatever the interleaving happened to leave.
	//
	// This is what a large negative drift has been. Measured at -217, -227
	// and -251 across three campaigns, each time with the newest version of
	// every account being a `put = 1000` with consecutive timestamps in
	// account order — the seeding loop's own signature — and each time it
	// was the database that got the blame. It needs the nemesis to kill one
	// specific node out of six, which is the one-run-in-six it was seen at.
	//
	// The marker is the durable record that seeding already happened. It
	// lives in the cluster's base directory rather than any node's, so it
	// survives precisely the restart that causes this.
	if c.doSeed && !exists(c.marker) {
		// Retried, not fatal. This worker starts at the same moment as the
		// rest of the cluster, so its first attempts race the very first
		// leader election — and a worker that exited on that would take a
		// node down with it before the run had begun.
		deadline := time.Now().Add(3 * time.Minute)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			err := chaos.Seed(ctx, coord, c.accounts, chaos.StartingBalance)
			cancel()
			if err == nil {
				log.Printf("worker %d: seeded %d accounts", ccfg.NodeID, c.accounts)
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("seed: %w", err)
			}
			log.Printf("worker %d: seed attempt failed, retrying: %v", ccfg.NodeID, err)
			time.Sleep(time.Second)
		}
		if c.fill > 0 {
			ctx, cancel := context.WithDeadline(context.Background(), deadline.Add(5*time.Minute))
			err := chaos.Fill(ctx, coord, c.fill)
			cancel()
			if err != nil {
				return err
			}
			log.Printf("worker %d: filled %d bytes", ccfg.NodeID, c.fill)
		}
		// The marker is what tells the other workers the balances are
		// final. Without it they transfer against a half-seeded ledger
		// while a retry resets the accounts underneath them, and the total
		// changes for a reason that has nothing to do with the database.
		if c.marker != "" {
			if err := os.WriteFile(c.marker, []byte("seeded"), 0o644); err != nil {
				return fmt.Errorf("write ready marker: %w", err)
			}
		}
	} else if c.marker != "" {
		// Wait for the seeder — or, for a seeder that has already seeded and
		// been restarted, return at once. A transfer against an unseeded
		// account fails anyway; the point is to not transfer against a
		// ledger that is about to be reset.
		deadline := time.Now().Add(5 * time.Minute)
		for {
			if _, err := os.Stat(c.marker); err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("worker %d: seeding never completed", ccfg.NodeID)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	if c.noTransfers {
		log.Printf("worker %d: serving, no transfers", ccfg.NodeID)
		select {} // SIGTERM ends the process
	}
	r := rand.New(rand.NewSource(c.seed))
	ids := chaos.AccountIDs(c.accounts)
	// Continue above whatever this node's previous life reached. Starting
	// from zero makes the new life's records collide with the old ones in
	// the replay's (node, seq) map, silently erasing every committed
	// transfer the earlier life made.
	seq := resumeSeq
	for {
		select {
		case <-stopped:
			// Idle but alive: the node keeps serving raft so the cluster
			// can converge and answer the final read.
			time.Sleep(200 * time.Millisecond)
			continue
		default:
		}
		seq++
		from := ids[r.Intn(len(ids))]
		to := ids[r.Intn(len(ids))]
		if from == to {
			continue
		}
		amount := int64(1 + r.Intn(5))
		op := chaos.Op{Seq: seq, Node: ccfg.NodeID, From: from, To: to,
			Amount: amount, Status: chaos.StatusUnknown}

		// The record goes down as UNKNOWN before the transfer is attempted.
		// A worker killed mid-transaction leaves exactly that, and it is
		// the truth: nobody knows the outcome.
		if err := l.Append(op); err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		// Not fatal whatever it returns. Under a nemesis most failures are
		// the cluster being unavailable for a moment, and a worker that
		// exited on one would remove a node the test did not choose to
		// remove.
		//
		// Transfer decides between ABORTED and UNKNOWN itself, because only
		// it knows how far the transaction got. A commit whose wait died
		// with a killed node is UNKNOWN, not aborted.
		status, commitTS, _ := chaos.TransferObserved(ctx, coord, from, to, amount,
			func(fromWas, toWas int64, startTS uint64) {
				op.FromWas, op.ToWas, op.StartTS = fromWas, toWas, startTS
			})
		cancel()
		op.Status, op.CommitTS = status, commitTS
		if err := l.Append(op); err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// exists reports whether a path is present. An empty path is never present,
// so a worker run without a marker still seeds.
func exists(path string) bool {
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

func writeSnapshot(ctx context.Context, coord *txn.Coordinator, c cfg) error {
	if c.snapshot == "" {
		return nil
	}
	// Retried until the deadline. The read can fail for reasons that
	// resolve themselves in a moment -- a barrier refusing while the
	// replica catches up, a lock a coordinator has not cleaned up yet --
	// and giving up on the first one cost the whole run its verdict:
	// no snapshot, no balances, nothing judged. Roughly one run in twelve.
	var bal map[uint64]int64
	var readTS uint64
	for attempt := 0; ; attempt++ {
		var err error
		bal, readTS, err = chaos.ReadBalances(ctx, coord, c.accounts)
		if err == nil {
			break
		}
		log.Printf("worker: snapshot read attempt %d: %v", attempt+1, err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("reading balances (%d attempts): %w", attempt+1, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	b, err := json.Marshal(chaos.Snapshot{ReadTS: readTS, Balances: bal})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(".", "snap")
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// Renamed into place, so the supervisor never reads a half-written
	// snapshot and reports a phantom violation.
	return os.Rename(f.Name(), c.snapshot)
}

//go:build chaos

// Command worker is a triegraph cluster node that also drives the chaos
// harness's bank workload.
//
// One process, because there is no alternative: plan.Compile builds
// exec.NewKVWriteSource(env.Txn) and Distributed.Run hands it a READ
// transaction, so MERGE over the distributed engine fails; and
// txn.ClusterRouter writes by passing a closure to Node.Write, which cannot
// cross a process boundary. Until the cluster grows a write RPC, a
// transactional workload has to live inside a node.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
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
	accounts := flag.Int("accounts", 64, "number of bank accounts")
	seed := flag.Int64("seed", 1, "workload seed")
	seedAccounts := flag.Bool("seed-accounts", false,
		"seed the account balances; exactly one worker should do this")
	readyMarker := flag.String("ready-marker", "",
		"path the seeding worker creates, and the others wait for")
	flag.Parse()

	if err := run(cfg{
		path: *cfgPath, pdList: *pdList, oplog: *oplog, snapshot: *snapshot,
		httpAddr: *httpAddr, accounts: *accounts, seed: *seed, doSeed: *seedAccounts,
		marker: *readyMarker,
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
	accounts int
	seed     int64
	doSeed   bool
	marker   string
}

func run(c cfg) error {
	ccfg, err := cluster.LoadConfig(c.path)
	if err != nil {
		return err
	}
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
	srv := &http.Server{Addr: c.httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.ListenAndServe() }()

	addrs := map[uint64]string{}
	for i, a := range strings.Split(c.pdList, ",") {
		addrs[uint64(i+1)] = strings.TrimSpace(a)
	}
	pc, err := pd.NewClient(addrs, pd.ClientOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = pc.Close() }()

	l, err := chaos.NewOpLog(c.oplog)
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }()

	coord := txn.NewCoordinator(pc, &txn.ClusterRouter{Node: node, PD: pc}, 10_000)

	// SIGTERM is the ONE graceful stop in this harness, and it exists to
	// produce a reading: two processes cannot open one Badger directory, so
	// the supervisor cannot read balances itself while a worker holds the
	// store. Every other stop is a SIGKILL.
	// SIGUSR1 stops the workload without stopping the node.
	//
	// The supervisor needs the cluster QUIESCED before it reads final
	// balances: ClusterRouter.Get reads the local store with no read
	// barrier (raftx.ReadIndexWait exists and the transaction path does not
	// use it), so a snapshot read served by a lagging replica is missing
	// commits at or below its own read timestamp. With writes stopped every
	// replica converges and any of them can answer correctly.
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

	if c.doSeed {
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
		// Wait for the seeder. A transfer against an unseeded account fails
		// anyway; the point is to not transfer against a ledger that is
		// about to be reset.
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

	r := rand.New(rand.NewSource(c.seed))
	ids := chaos.AccountIDs(c.accounts)
	var seq uint64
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
		terr := chaos.Transfer(ctx, coord, from, to, amount)
		cancel()

		op.Status = chaos.StatusCommitted
		if terr != nil {
			// Aborted, not fatal. Under a nemesis most failures are the
			// cluster being unavailable for a moment, and a worker that
			// exited on one would remove a node the test did not choose to
			// remove.
			op.Status = chaos.StatusAborted
		}
		if err := l.Append(op); err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func writeSnapshot(ctx context.Context, coord *txn.Coordinator, c cfg) error {
	if c.snapshot == "" {
		return nil
	}
	bal, err := chaos.ReadBalances(ctx, coord, c.accounts)
	if err != nil {
		return err
	}
	b, err := json.Marshal(bal)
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

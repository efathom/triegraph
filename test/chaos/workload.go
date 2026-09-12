//go:build chaos

package chaos

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// Cluster is a supervised set of nodes that are ALSO the workload drivers.
//
// The workers are the nodes, not separate processes beside them: two
// processes cannot open one Badger directory, and there is no write path
// into a cluster from outside a node — so the workload has to live where
// the data does.
type Cluster struct {
	*Supervisor
	pd       *Supervisor
	accounts int
}

// BuildWorker compiles the workload binary once per test binary.
func BuildWorker(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "chaos-worker")
	cmd := exec.Command("go", "build", "-tags", "chaos", "-o", out, "triegraph/test/chaos/worker")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build worker: %v\n%s", err, b)
	}
	return out
}

// StartWithWorkload brings up a 3-node PD and n storage nodes, each of
// which is a worker driving the bank workload.
func StartWithWorkload(t *testing.T, n, accounts int) *Cluster {
	t.Helper()
	pdc := StartPDFor(t, 3, n)
	pdc.WaitReady(t)

	s := &Supervisor{
		bin:      BuildWorker(t),
		specs:    map[uint64]NodeSpec{},
		procs:    map[uint64]*exec.Cmd{},
		expected: map[*exec.Cmd]bool{},
		done:     map[*exec.Cmd]chan struct{}{},
		dir:      t.TempDir(),
		role:     "",
		cfgFlag:  "--cluster-config",
		parts:    2,
	}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		s.ids = append(s.ids, id)
		s.specs[id] = s.makeSpec(t, id)
	}
	backends := map[uint64]string{}
	for id, spec := range s.specs {
		backends[id] = spec.BindAddr
	}
	s.proxy = NewLinkProxy(t, backends, s.ids)
	for _, id := range s.ids {
		s.writeConfig(t, id, s.ids)
	}

	c := &Cluster{Supervisor: s, pd: pdc, accounts: accounts}
	// PD must know the topology before any worker tries to route a key:
	// TxnRouter.RouteKey asks the directory, and an empty directory
	// fails every transaction. Bootstrapping from the supervisor keeps it
	// out of the workers, where N of them racing to do it would be N-1
	// wasted round trips.
	bootstrapPD(t, pdc, s.ids, s.partitions())
	// Exactly one worker seeds. N workers seeding the same accounts is
	// N-1 write conflicts before the run has begun.
	s.extraArgs = func(id uint64) []string {
		args := []string{
			"--pd", pdc.AddrList(),
			"--oplog", c.OpLogPath(id),
			"--snapshot", c.SnapshotPath(id),
			"--accounts", strconv.Itoa(accounts),
			"--seed", strconv.FormatUint(id, 10),
			"--ready-marker", c.MarkerPath(),
		}
		if id == s.ids[0] {
			args = append(args, "--seed-accounts")
		}
		return args
	}
	for _, id := range s.ids {
		s.spawn(t, id)
	}
	t.Cleanup(s.StopAll)
	return c
}

// PDClient returns a client on the run's PD cluster, closed with the test.
func (c *Cluster) PDClient(t *testing.T) *pd.Client {
	t.Helper()
	addrs := map[uint64]string{}
	for _, id := range c.pd.AllIDs() {
		addrs[id] = c.pd.specs[id].BindAddr
	}
	cli, err := pd.NewClient(addrs, pd.ClientOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("pd client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// MarkerPath is the file the seeding worker creates when the ledger is
// final. Shared across workers, so it lives in the cluster's base
// directory rather than any one node's.
func (c *Cluster) MarkerPath() string { return filepath.Join(c.dir, "seeded") }

// OpLogPath is where a worker appends what it attempted.
func (c *Cluster) OpLogPath(id uint64) string {
	return filepath.Join(c.Dir(id), "ops.log")
}

// SnapshotPath is where a worker writes final balances on SIGTERM.
func (c *Cluster) SnapshotPath(id uint64) string {
	return filepath.Join(c.Dir(id), "balances.json")
}

// ReadAllOps merges every worker's operation log.
func (c *Cluster) ReadAllOps(t *testing.T) []Op {
	t.Helper()
	var all []Op
	for _, id := range c.AllIDs() {
		ops, err := ReadOpLog(c.OpLogPath(id))
		if err != nil {
			t.Fatalf("reading node %d's oplog: %v", id, err)
		}
		all = append(all, ops...)
	}
	return all
}

// WaitSeeded blocks until some worker has logged an operation, which means
// seeding finished and transfers have begun.
func (c *Cluster) WaitSeeded(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		// The marker means the ledger is final. Waiting for a committed
		// transfer instead would let the run start while a seed retry was
		// still resetting accounts underneath it.
		if _, err := os.Stat(c.MarkerPath()); err == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	c.DumpLogs(t, 30)
	t.Fatal("seeding never completed; the workload never started")
}

// WaitConverged blocks until at least two live nodes report the same
// applied index, so the digests below compare something meaningful.
func (c *Cluster) WaitConverged(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		seen := map[uint64]int{}
		for _, id := range c.Alive() {
			// A running node holds its Badger lock, so this can only read
			// the stores of nodes that are down. Skip the ones that are up.
			dg, err := StoreDigest(c.DataDir(id), 1)
			if err != nil {
				continue
			}
			seen[dg.Applied]++
		}
		for _, n := range seen {
			if n >= 2 {
				return
			}
		}
		time.Sleep(time.Second)
	}
	t.Log("nodes did not visibly converge before the deadline; " +
		"CompareReplicas will report whether anything was comparable")
}

// FinalBalances stops one worker gracefully and reads the snapshot it
// writes on the way out.
//
// SIGTERM rather than SIGKILL for exactly one node, because two processes
// cannot open one Badger directory: the supervisor cannot read balances
// itself while a worker holds the store, and a worker has no RPC surface to
// ask. This is the only graceful stop in the harness.
func (c *Cluster) FinalBalances(t *testing.T, d time.Duration) (map[uint64]int64, uint64, error) {
	t.Helper()
	// Quiesce first. This used to be a workaround for a real gap:
	// the router's Get read the local store with no barrier, and a run
	// whose node 1 was 2870 entries behind reported a drift of -43 for
	// exactly that reason. TxnRouter.Get takes a barrier now, so the read
	// itself no longer needs the workload stopped.
	//
	// It stays because the DIGEST does. Replicas can only be compared byte
	// for byte once nothing is being written to them.
	for _, id := range c.Alive() {
		c.signal(id, syscall.SIGUSR1)
	}
	c.WaitQuiesced(t, 60*time.Second)
	var lastErr error
	for _, id := range c.Alive() {
		path := c.SnapshotPath(id)
		_ = os.Remove(path)
		c.Terminate(id)

		deadline := time.Now().Add(d)
		for time.Now().Before(deadline) {
			b, err := os.ReadFile(path)
			if err == nil {
				var snap Snapshot
				if err := json.Unmarshal(b, &snap); err != nil {
					lastErr = err
					break
				}
				return snap.Balances, snap.ReadTS, nil
			}
			// The worker exits once it has written or given up, and the
			// reaper drops it from the live set when it does. A worker
			// that gave up used to be waited on for the full d anyway --
			// six of them in turn made a 687-second run -- because
			// nothing noticed the exit.
			if !c.Running(id) {
				// One more look: the rename may have landed between the
				// read above and the exit.
				if b, err := os.ReadFile(path); err == nil {
					var snap Snapshot
					if err := json.Unmarshal(b, &snap); err == nil {
						return snap.Balances, snap.ReadTS, nil
					}
				}
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Logf("node %d did not produce a balance snapshot; trying another", id)
	}
	if lastErr != nil {
		return nil, 0, lastErr
	}
	return nil, 0, errNoSnapshot
}

// bootstrapPD publishes the storage topology so the directory can route.
func bootstrapPD(t *testing.T, pdc *Supervisor, voters []uint64, parts int) {
	t.Helper()
	addrs := map[uint64]string{}
	for _, id := range pdc.AllIDs() {
		addrs[id] = pdc.specs[id].BindAddr
	}
	cli, err := pd.NewClient(addrs, pd.ClientOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("pd client: %v", err)
	}
	defer func() { _ = cli.Close() }()

	req := &rpc.BootstrapRequest{}
	for _, id := range voters {
		req.Stores = append(req.Stores, &rpc.StorePb{
			Id: id, Addr: "node-" + strconv.FormatUint(id, 10),
		})
	}
	for p := 0; p < parts; p++ {
		r := shardBounds(p, parts)
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id: uint32(p + 1), Voters: append([]uint64(nil), voters...),
			RangeLo: r.Lo, RangeHi: r.Hi,
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := cli.Bootstrap(ctx, req); err == nil {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("bootstrap PD: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// shardBounds splits the keyspace into contiguous slices, matching what
// test/cluster's harness does so the two agree on where a boundary is.
func shardBounds(i, parts int) kv.VIDRange {
	step := (^uint64(0)) / uint64(parts)
	lo := step * uint64(i)
	hi := lo + step
	if i == parts-1 {
		hi = ^uint64(0)
	}
	return kv.VIDRange{Lo: lo, Hi: hi}
}

// WaitQuiesced waits for the workload to stop and the cluster to settle.
//
// Judged by the operation logs going still: once no worker appends a record
// for two consecutive checks, nothing is being written and the replicas can
// catch up.
func (c *Cluster) WaitQuiesced(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	last := -1
	still := 0
	for time.Now().Before(deadline) {
		n := len(c.ReadAllOps(t))
		if n == last {
			still++
			if still >= 2 {
				// Settled. The extra wait is NOT cosmetic: a node the
				// nemesis restarted seconds before the end may still be
				// replaying its log, and the byte-for-byte replica
				// comparison needs it caught up. Long enough for a restarted
				// follower to finish.
				time.Sleep(30 * time.Second)
				return
			}
		} else {
			still = 0
		}
		last = n
		time.Sleep(2 * time.Second)
	}
	t.Log("the workload did not visibly stop; the final read may be torn")
}

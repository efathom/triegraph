//go:build chaos

package chaos

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j/config"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// GATE (M5-1 spec, verification 5): the bank, written in Cypher and sent
// through the official Neo4j driver, under the same nemesis as the
// Percolator bank. Every node's worker transfers through its own node's
// Bolt port, as ExecuteWrite transactions the driver retries on its own;
// afterwards the total is unchanged and every replica holds the same bytes.
//
// What it exercises that TestNemesisLosesNothing does not: the direct
// keyspace and its two-phase commit (managed stores), Cypher's reads and
// SETs, the driver's retry on the transient codes, and Bolt sessions torn
// down by a killed or paused node in the middle of a transaction.
//
// Every node votes in every partition, as in the Percolator bank, so the
// nemesis's merges can run as well as its splits. A Cypher CREATE takes its
// id from the creating node's lowest partition, so the accounts are created
// in partition 1, bootstrapped with a NARROW range ([0, 256): room for the
// 128 accounts and ids burnt by retried seeds); partition 1 is then split
// until it ends at 64, which puts the accounts in two partitions and most
// transfers across both. From there the nemesis splits and merges them
// under load.
//
// Every node also CREATEs nodes of its own, with an invariant of their own:
// each acknowledged one is there exactly once.
func TestNemesisCypherBankLosesNothing(t *testing.T) {
	dur := nemesisDuration(t)
	const nodes, accounts = 6, 128
	d := StartDaemons(t, DaemonOptions{
		Nodes: nodes, Parts: 2,
		Ranges: []kv.VIDRange{{Lo: 0, Hi: 256}, {Lo: 256, Hi: ^uint64(0)}},
	})
	d.WaitServing(t, 2*time.Minute)
	drivers := map[uint64]neo4j.DriverWithContext{}
	for _, id := range d.AllIDs() {
		drv, err := neo4j.NewDriverWithContext("bolt://"+d.BoltAddr(id), neo4j.NoAuth(),
			func(c *config.Config) {
				c.MaxTransactionRetryTime = 15 * time.Second
				c.SocketConnectTimeout = 2 * time.Second
				c.ConnectionAcquisitionTimeout = 5 * time.Second
			})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = drv.Close(context.Background()) })
		drivers[id] = drv
	}

	pdc, err := pd.NewClient(d.PDAddrs(), pd.ClientOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pdc.Close() })
	seedCypherBank(t, d, drivers, accounts)
	splitLowestUntil(t, d, pdc, accounts/2)
	ids := make([]uint64, accounts)
	for i := range ids {
		ids[i] = uint64(i)
	}

	seed := time.Now().UnixNano()
	if v := os.Getenv("CHAOS_SEED"); v != "" {
		if s, err := strconv.ParseInt(v, 10, 64); err == nil {
			seed = s
		}
	}
	t.Logf("cypher bank: nemesis seed %d, duration %s — replay with CHAOS_SEED=%d", seed, dur, seed)

	// The workers: one per node, each on its own node's Bolt port.
	// Besides its transfers, every node CREATEs: an id allocation is a
	// write of its own, proposed outside the transaction, and the one step
	// a failover could hang a session on for good.
	ledger := &cypherLedger{}
	created := &createLedger{status: map[string]string{}}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range d.AllIDs() {
		wg.Add(1)
		go func(node uint64) {
			defer wg.Done()
			cypherWorker(drivers[node], node, seed, accounts, ledger, stop)
		}(id)
		wg.Add(1)
		go func(node uint64) {
			defer wg.Done()
			createWorker(drivers[node], node, created, stop)
		}(id)
	}

	// No replace fault: the workers and the final reads are tied to the
	// Bolt drivers of the nodes started here. The Percolator bank's
	// workers are its nodes, so TestNemesisLosesNothing runs it.
	n := NewNemesis(t, d.Supervisor, NemesisConfig{Seed: seed, Period: 3 * time.Second, PD: pdc, NoReplace: true})
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	events := n.Run(ctx)
	cancel()
	close(stop)
	wg.Wait()
	t.Logf("nemesis applied %d faults; topology changed %d times", len(events), n.TopologyChanges())
	if len(events) == 0 {
		t.Fatal("the nemesis applied no faults; the run proves nothing")
	}
	// As in the Percolator bank: a run in which nothing split has not
	// tested split under load, and must say so rather than pass quietly.
	requested := 0
	for _, e := range events {
		if e.Kind == "split" || e.Kind == "merge" {
			requested++
		}
	}
	if requested > 0 && n.TopologyChanges() == 0 {
		t.Errorf("the nemesis requested %d splits and merges but the directory never changed; "+
			"split under load was NOT exercised", requested)
		d.grepLogs(t, "operator", 20)
	}

	// Everything healed: let the cluster settle (and every lock a killed
	// coordinator left pass its TTL) before it is judged.
	d.WaitReady(t)
	d.WaitServing(t, 2*time.Minute)
	time.Sleep(15 * time.Second)
	// Counted once the cluster has settled: a node the nemesis restarted
	// near the end may be caught up by a copy only now.
	requireCopies(t, d.Supervisor)
	if exits := d.Exits(); len(exits) > 0 {
		for _, e := range exits {
			t.Error(e.String())
		}
		d.DumpLogs(t, 40)
	}

	ops := ledger.all()
	counts := map[string]int{}
	for _, op := range ops {
		counts[op.Status]++
	}
	t.Logf("workload: %d transfers attempted: %d committed, %d aborted, %d unknown outcome",
		len(ops), counts[StatusCommitted], counts[StatusAborted], counts[StatusUnknown])
	if missing := ledger.unmatched(); missing > 0 {
		t.Errorf("%d transfers matched other than one row: an account was missing or duplicated", missing)
	}
	if counts[StatusCommitted] < 50 {
		d.DumpLogs(t, 40)
		t.Fatalf("only %d transfers committed; the workload was not exercising the cluster",
			counts[StatusCommitted])
	}

	tally := map[string]int{}
	for _, st := range created.all() {
		tally[st]++
	}
	t.Logf("workload: %d CREATEs attempted: %d committed, %d aborted, %d unknown outcome; longest %s",
		len(created.all()), tally[StatusCommitted], tally[StatusAborted], tally[StatusUnknown], created.longest)
	if tally[StatusCommitted] < 50 {
		d.DumpLogs(t, 40)
		t.Fatalf("only %d CREATEs committed; the workload was not exercising the cluster",
			tally[StatusCommitted])
	}

	bal, err := cypherBalances(t, d, drivers, 90*time.Second)
	if err != nil {
		d.DumpLogs(t, 40)
		dumpEvents(t, events)
		t.Fatalf("reading final balances: %v — the run is INCONCLUSIVE: "+
			"neither the bank invariant nor replica divergence was checked", err)
	}
	// INVARIANT: conservation. Every transfer is one transaction, so its
	// two SETs land together or not at all — an unknown outcome included.
	evidence := ""
	if err := CheckConservationOf(bal, int64(accounts)*StartingBalance, accounts); err != nil {
		t.Errorf("CYPHER BANK INVARIANT VIOLATED (seed %d): %v", seed, err)
		// Every transfer is final (the workers stopped before the read), so
		// the replay counts all of them: read timestamp 0.
		explainDrift(t, ops, bal, ids, 0)
		evidence = preserveCypherEvidence(t, d, seed, ops, bal)
		dumpEvents(t, events)
		d.DumpLogs(t, 20)
	}

	// INVARIANT: every acknowledged CREATE is there exactly once, every
	// refused one is not, and one whose outcome is unknown is there at most
	// once. And nothing is there that nobody created.
	got, err := createdNodes(t, d, drivers, 90*time.Second)
	if err != nil {
		d.DumpLogs(t, 40)
		dumpEvents(t, events)
		t.Fatalf("reading the created nodes: %v — the run is INCONCLUSIVE: "+
			"the CREATE invariant was not checked", err)
	}
	if err := checkCreated(created.all(), got); err != nil {
		t.Errorf("CYPHER CREATE INVARIANT VIOLATED (seed %d): %v", seed, err)
		if evidence == "" {
			evidence = preserveCypherEvidence(t, d, seed, ops, bal)
		}
		dumpEvents(t, events)
		d.DumpLogs(t, 20)
	}

	// DIVERGENCE: every replica at the same applied index holds the same
	// bytes — and every store reopens after its SIGKILLs.
	d.StopAll()
	time.Sleep(2 * time.Second)
	if evidence != "" {
		var vanished []uint64
		for _, id := range ids {
			if _, ok := bal[id]; !ok {
				vanished = append(vanished, id)
			}
		}
		dumpAccountRows(t, d, evidence, vanished)
	}
	all := map[uint64]map[uint32]Digest{}
	for _, id := range d.AllIDs() {
		ds, err := StoreDigests(d.DataDir(id))
		if err != nil {
			t.Fatalf("node %d's store did not reopen after the run: %v", id, err)
		}
		all[id] = ds
		for pid, dg := range ds {
			t.Logf("node %d partition %d: applied %d, %d rows, %s", id, pid, dg.Applied, dg.Rows, dg.Sum[:12])
		}
	}
	if err := CompareReplicasByPartition(all); err != nil {
		t.Errorf("%v", err)
		ExplainDivergence(t, dataDirs(d.Supervisor), all)
		dumpEvents(t, events)
	}
}

// cypherTransfer moves amount between two accounts in one statement: both
// reads, both writes. RETURN gives the balances after, from which the
// bases it read follow.
const cypherTransfer = "MATCH (a:Account {id: $from}), (b:Account {id: $to}) " +
	"SET a.balance = a.balance - $amount, b.balance = b.balance + $amount " +
	"RETURN a.balance, b.balance"

// errNotOneRow aborts a transfer whose MATCH did not find exactly its two
// accounts: a plain error, which the driver does not retry.
var errNotOneRow = errors.New("chaos: the transfer matched other than one row")

// cypherLedger is the workers' operation log. In memory: the workers run
// in the test process, which the nemesis never kills.
type cypherLedger struct {
	mu        sync.Mutex
	ops       []Op
	notOneRow int
}

func (l *cypherLedger) add(op Op, notOneRow bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ops = append(l.ops, op)
	if notOneRow {
		l.notOneRow++
	}
}

func (l *cypherLedger) all() []Op {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Op(nil), l.ops...)
}

func (l *cypherLedger) unmatched() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.notOneRow
}

// cypherWorker transfers through one node until stop closes.
func cypherWorker(drv neo4j.DriverWithContext, node uint64, seed int64, accounts int,
	ledger *cypherLedger, stop <-chan struct{}) {
	r := rand.New(rand.NewSource(seed + int64(node)))
	var seq uint64
	for {
		select {
		case <-stop:
			return
		default:
		}
		from, to := r.Intn(accounts), r.Intn(accounts)
		if from == to {
			continue
		}
		seq++
		op := Op{Seq: seq, Node: node, From: uint64(from), To: uint64(to),
			Amount: int64(1 + r.Intn(5))}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		sess := drv.NewSession(ctx, neo4j.SessionConfig{})
		var fromNow, toNow int64
		_, err := sess.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
			res, err := tx.Run(ctx, cypherTransfer, map[string]any{
				"from": int64(from), "to": int64(to), "amount": op.Amount,
			})
			if err != nil {
				return nil, err
			}
			recs, err := res.Collect(ctx)
			if err != nil {
				return nil, err
			}
			if len(recs) != 1 {
				return nil, fmt.Errorf("%w: %d rows", errNotOneRow, len(recs))
			}
			fromNow, _ = recs[0].Values[0].(int64)
			toNow, _ = recs[0].Values[1].(int64)
			return nil, nil
		})
		op.Status = transferOutcome(err)
		if op.Status == StatusCommitted {
			op.FromWas, op.ToWas = fromNow+op.Amount, toNow-op.Amount
			op.CommitTS = bookmarkTS(sess.LastBookmarks())
		}
		_ = sess.Close(context.Background())
		cancel()
		ledger.add(op, errors.Is(err, errNotOneRow))
		if err != nil {
			// A node that is down refuses at once; do not spin on it.
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// createLedger is what each attempted CREATE, by its key, was told.
type createLedger struct {
	mu      sync.Mutex
	status  map[string]string
	longest time.Duration
}

func (l *createLedger) add(key, status string, took time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.status[key] = status
	l.longest = max(l.longest, took)
}

func (l *createLedger) all() map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.status)
}

// createWorker creates nodes through one node until stop closes, each with
// a key of its own.
func createWorker(drv neo4j.DriverWithContext, node uint64, ledger *createLedger, stop <-chan struct{}) {
	for seq := 0; ; seq++ {
		select {
		case <-stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
		key := fmt.Sprintf("%d-%d", node, seq)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		sess := drv.NewSession(ctx, neo4j.SessionConfig{})
		start := time.Now()
		_, err := sess.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
			res, err := tx.Run(ctx, "CREATE (:Made {key: $key, node: $node})",
				map[string]any{"key": key, "node": int64(node)})
			if err != nil {
				return nil, err
			}
			_, err = res.Consume(ctx)
			return nil, err
		})
		_ = sess.Close(context.Background())
		cancel()
		ledger.add(key, transferOutcome(err), time.Since(start))
	}
}

// createdNodes counts the nodes the create workers made, by key, in one
// snapshot.
func createdNodes(t *testing.T, d *Daemons, drivers map[uint64]neo4j.DriverWithContext,
	within time.Duration) (map[string]int, error) {
	t.Helper()
	deadline := time.Now().Add(within)
	var lastErr error
	for time.Now().Before(deadline) {
		for _, id := range d.Alive() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			sess := drivers[id].NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeRead})
			out, err := sess.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
				res, err := tx.Run(ctx, "MATCH (m:Made) RETURN m.key", nil)
				if err != nil {
					return nil, err
				}
				got := map[string]int{}
				for res.Next(ctx) {
					key, _ := res.Record().Values[0].(string)
					got[key]++
				}
				return got, res.Err()
			})
			_ = sess.Close(context.Background())
			cancel()
			if err == nil {
				return out.(map[string]int), nil
			}
			lastErr = fmt.Errorf("node %d: %w", id, err)
			t.Logf("reading the created nodes: %v", lastErr)
		}
		time.Sleep(time.Second)
	}
	return nil, lastErr
}

// checkCreated compares what each CREATE was told with how many nodes it
// left.
func checkCreated(status map[string]string, got map[string]int) error {
	var bad []string
	for key, st := range status {
		n := got[key]
		switch {
		case st == StatusCommitted && n != 1,
			st == StatusAborted && n != 0,
			st == StatusUnknown && n > 1:
			bad = append(bad, fmt.Sprintf("%s: %s, found %d", key, st, n))
		}
	}
	for key, n := range got {
		if _, ok := status[key]; !ok {
			bad = append(bad, fmt.Sprintf("%q: never created, found %d", key, n))
		}
	}
	if len(bad) == 0 {
		return nil
	}
	sort.Strings(bad)
	return fmt.Errorf("%d of %d CREATEs: %s", len(bad), len(status), strings.Join(bad[:min(len(bad), 20)], "; "))
}

// transferOutcome reads what ExecuteWrite's error says about the transfer.
//
// Only a server's verdict is an abort: a Neo4j error other than
// TransactionCommitFailed means the server answered and nothing of the
// transaction was committed (a refused statement, or a COMMIT refused on a
// conflict, a transient failure or a read-gate timeout). Everything else —
// TransactionCommitFailed, a connection that died during COMMIT, a
// deadline, retries exhausted on any of these — may have committed, and is
// recorded as UNKNOWN, which the replay treats as "landed or not".
func transferOutcome(err error) string {
	if err == nil {
		return StatusCommitted
	}
	if errors.Is(err, errNotOneRow) {
		return StatusAborted
	}
	last := err
	var limit *neo4j.TransactionExecutionLimit
	if errors.As(err, &limit) {
		if len(limit.Errors) == 0 {
			return StatusUnknown
		}
		last = limit.Errors[len(limit.Errors)-1]
	}
	var nerr *neo4j.Neo4jError
	if errors.As(last, &nerr) && nerr.Code != "Neo.DatabaseError.Transaction.TransactionCommitFailed" {
		return StatusAborted
	}
	return StatusUnknown
}

// bookmarkTS reads the commit timestamp out of a bookmark
// ("triegraph:<commitTS>"), or 0.
func bookmarkTS(bms neo4j.Bookmarks) uint64 {
	for _, b := range bms {
		if ts, ok := strings.CutPrefix(b, "triegraph:"); ok {
			if v, err := strconv.ParseUint(ts, 10, 64); err == nil {
				return v
			}
		}
	}
	return 0
}

// splitLowestUntil asks PD to split the partition holding vertex 0 until it
// ends at or below hi, waiting for each split to reach the directory.
func splitLowestUntil(t *testing.T, d *Daemons, pdc *pd.Client, hi uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		pdc.InvalidateDirectory()
		dir, err := pdc.Directory(ctx)
		cancel()
		if err != nil {
			t.Fatalf("directory: %v", err)
		}
		var low uint32
		for pid, p := range dir.Partitions {
			if p.Range.Lo == 0 && !p.Range.Empty() {
				low = pid
			}
		}
		if low != 0 && dir.Partitions[low].Range.Hi <= hi {
			t.Logf("partition %d holds [0, %d): the accounts span %d partitions",
				low, dir.Partitions[low].Range.Hi, len(dir.Partitions))
			return
		}
		if time.Now().After(deadline) {
			d.DumpLogs(t, 30)
			t.Fatalf("partition %d still holds %v after 3 minutes of split requests",
				low, dir.Partitions[low].Range)
		}
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		if err := pdc.RequestOperator(ctx, rpc.Operator_SPLIT, low); err != nil {
			t.Logf("split of partition %d: %v", low, err)
		}
		cancel()
		time.Sleep(2 * time.Second)
	}
}

// seedCypherBank creates the accounts through node 1, in partition 1, and
// checks the ledger before any transfer runs. MERGE, so a seed retried
// after an unknown outcome cannot create an account twice.
func seedCypherBank(t *testing.T, d *Daemons, drivers map[uint64]neo4j.DriverWithContext, accounts int) {
	t.Helper()
	for i := 0; i < accounts; i++ {
		const node = 1
		deadline := time.Now().Add(2 * time.Minute)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			sess := drivers[node].NewSession(ctx, neo4j.SessionConfig{})
			_, err := sess.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
				// The padding is a property no query reads: it makes each
				// bank partition large enough to need a partition copy
				// that a fault can interrupt (seedPadBytes).
				res, err := tx.Run(ctx, "MERGE (a:Account {id: $id}) ON CREATE SET a.balance = $b, a.pad = $pad",
					map[string]any{"id": int64(i), "b": StartingBalance, "pad": padString(uint64(i))})
				if err != nil {
					return nil, err
				}
				_, err = res.Consume(ctx)
				return nil, err
			})
			_ = sess.Close(context.Background())
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				d.DumpLogs(t, 30)
				t.Fatalf("seeding account %d through node %d: %v", i, node, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	bal, err := cypherBalances(t, d, drivers, time.Minute)
	if err != nil {
		t.Fatalf("reading the seeded ledger: %v", err)
	}
	if err := CheckConservationOf(bal, int64(accounts)*StartingBalance, accounts); err != nil {
		t.Fatalf("the seeded ledger is wrong before any transfer: %v", err)
	}
	t.Logf("seeded %d accounts of %d", accounts, StartingBalance)
}

// padString is an account's padding as a Cypher string: its pad bytes as
// hex, half as many bytes so the property is seedPadBytes long.
func padString(id uint64) string { return hex.EncodeToString(pad(id)[:seedPadBytes/2]) }

// cypherBalances reads every account in ONE read transaction — one
// snapshot — trying each live node in turn until one answers. An account
// id read twice is an error: the ledger holds a duplicate.
func cypherBalances(t *testing.T, d *Daemons, drivers map[uint64]neo4j.DriverWithContext,
	within time.Duration) (map[uint64]int64, error) {
	t.Helper()
	deadline := time.Now().Add(within)
	var lastErr error
	for time.Now().Before(deadline) {
		for _, id := range d.Alive() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			sess := drivers[id].NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeRead})
			out, err := sess.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
				res, err := tx.Run(ctx, "MATCH (a:Account) RETURN a.id, a.balance", nil)
				if err != nil {
					return nil, err
				}
				recs, err := res.Collect(ctx)
				if err != nil {
					return nil, err
				}
				bal := map[uint64]int64{}
				for _, r := range recs {
					k, _ := r.Values[0].(int64)
					v, _ := r.Values[1].(int64)
					if _, dup := bal[uint64(k)]; dup {
						return nil, fmt.Errorf("account %d read twice: the ledger holds a duplicate", k)
					}
					bal[uint64(k)] = v
				}
				return bal, nil
			})
			_ = sess.Close(context.Background())
			cancel()
			if err == nil {
				return out.(map[uint64]int64), nil
			}
			lastErr = fmt.Errorf("node %d: %w", id, err)
			t.Logf("final read: %v", lastErr)
		}
		time.Sleep(time.Second)
	}
	return nil, lastErr
}

// preserveCypherEvidence copies the op log, the balances and every node's
// and PD's log out of the soon-to-be-deleted temp directories.
func preserveCypherEvidence(t *testing.T, d *Daemons, seed int64, ops []Op, bal map[uint64]int64) string {
	t.Helper()
	dir := filepath.Join(os.TempDir(), fmt.Sprintf("cypher-bank-evidence-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("preserve evidence: %v", err)
		return ""
	}
	var b strings.Builder
	for _, op := range ops {
		line, _ := json.Marshal(op)
		b.Write(line)
		b.WriteByte('\n')
	}
	_ = os.WriteFile(filepath.Join(dir, "ops.jsonl"), []byte(b.String()), 0o644)
	bj, _ := json.Marshal(map[string]any{"seed": seed, "balances": bal})
	_ = os.WriteFile(filepath.Join(dir, "balances.json"), bj, 0o644)
	for _, id := range d.AllIDs() {
		if lb, err := os.ReadFile(d.logPath(id)); err == nil {
			_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("node-%d.log", id)), lb, 0o644)
		}
	}
	for _, id := range d.PD.AllIDs() {
		if lb, err := os.ReadFile(d.PD.logPath(id)); err == nil {
			_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("pd-%d.log", id)), lb, 0o644)
		}
	}
	t.Logf("evidence preserved at %s", dir)
	return dir
}

// dumpAccountRows writes rows.txt into the evidence directory: on every
// node's stopped store, every partition's range record, and every VERSION
// (tombstones included) of every row that belongs to a vanished account's
// vertex -- found through any partition's external-id entries for those
// ids -- in every partition that holds one. What a key's history looks
// like on each replica is what tells a copy that never happened from a
// row hidden by a newer version, or a read that missed a partition.
func dumpAccountRows(t *testing.T, d *Daemons, dir string, accounts []uint64) {
	t.Helper()
	want := map[uint64]bool{}
	for _, a := range accounts {
		want[a] = true
	}
	var b strings.Builder
	for _, id := range d.AllIDs() {
		s, err := openStore(d.DataDir(id))
		if err != nil {
			fmt.Fprintf(&b, "node %d: reopen: %v\n", id, err)
			continue
		}
		fmt.Fprintf(&b, "== node %d\n", id)
		vids := map[uint64]bool{}
		var rows []kv.Op
		err = s.ScanVersions(nil, func(op kv.Op) error {
			k := op.Key
			if len(k) == kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagPartitionRange && len(op.Val) >= 16 {
				fmt.Fprintf(&b, "partition %d range [%d,%d) @%d del=%v\n", kv.PartitionOf(k),
					binary.BigEndian.Uint64(op.Val), binary.BigEndian.Uint64(op.Val[8:]), op.Version, op.Delete)
			}
			if len(k) == kv.HdrLen+2+8 && kv.Tag(k[kv.PIDLen]) == kv.TagExtID &&
				want[binary.BigEndian.Uint64(k[kv.HdrLen+2:])] && len(op.Val) == 8 {
				vids[binary.BigEndian.Uint64(op.Val)] = true
			}
			rows = append(rows, op)
			return nil
		})
		_ = s.Close()
		if err != nil {
			fmt.Fprintf(&b, "scan: %v\n", err)
			continue
		}
		for _, op := range rows {
			k := op.Key
			owner, ok := kv.OwnerVID(k)
			isExt := len(k) > kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagExtID &&
				len(k) == kv.HdrLen+2+8 && want[binary.BigEndian.Uint64(k[kv.HdrLen+2:])]
			if (ok && vids[owner]) || isExt {
				fmt.Fprintf(&b, "p%d tag%02x vid=%d key=%x @%d del=%v val=%x\n", kv.PartitionOf(k),
					k[kv.PIDLen], owner, k, op.Version, op.Delete, op.Val)
			}
		}
	}
	path := filepath.Join(dir, "rows.txt")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Logf("dump account rows: %v", err)
		return
	}
	t.Logf("vanished accounts' rows, every version on every replica: %s", path)
}

// grepLogs prints the last max lines of each node's log containing pat.
func (s *Supervisor) grepLogs(t *testing.T, pat string, max int) {
	t.Helper()
	for _, id := range s.AllIDs() {
		b, err := os.ReadFile(s.logPath(id))
		if err != nil {
			continue
		}
		var hits []string
		for _, ln := range strings.Split(string(b), "\n") {
			if strings.Contains(ln, pat) {
				hits = append(hits, ln)
			}
		}
		if len(hits) > max {
			hits = hits[len(hits)-max:]
		}
		t.Logf("node %d: lines matching %q:", id, pat)
		for _, h := range hits {
			t.Log("    " + h)
		}
	}
}

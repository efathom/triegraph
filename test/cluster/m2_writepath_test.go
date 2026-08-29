package clustertest

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/txn"
)

// REGRESSION: a transactional read-modify-write must be atomic against
// every other transaction on that key, whichever nodes they run on.
//
// The counter here is the whole bug in one number. Node.Write runs its
// closure through kv.Store.Simulate — on the CALLING node, against whatever
// that node has applied — and replicates the resulting Sets as blind
// effects, guarded only by n.writeLock(pid), a mutex on that node. Two
// coordinators on two nodes therefore both read the same old value, both
// pass their check, and the second entry to apply overwrites the first.
// Measured on the effects path, no faults, healthy cluster: 300 increments
// from three nodes left the counter at 100.
//
// M2-5 found this once (six concurrent writers all committed the same key)
// and latched Simulate against the propose. That latch is per-NODE, so it
// only held because the harness that found it drove every coordinator
// through one node. Six workers on six nodes is the case it never covered.
//
// internal/txn's steps now travel as COMMANDS and run at apply time, in Raft
// log order, so every increment that reports success is an increment the
// state machine actually made.
func TestATransactionalReadModifyWriteIsAtomicAcrossNodes(t *testing.T) {
	c := Start(t, 3, 1)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c.WaitForLeader(t, 1)

	k := key(1)
	seeder := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(c.LeaderID(1)), PD: p.Client()}, 10_000)
	tx, err := seeder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Set(k, encBalance(0))
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Recorded so a failure can be read rather than guessed at: which
	// transaction's increment went missing, what it read, and where its
	// timestamps sat relative to everyone else's.
	type success struct {
		node              uint64
		startTS, commitTS uint64
		from, to          int64
	}
	var (
		logMu sync.Mutex
		log   []success
	)

	const attempts = 60
	var wg sync.WaitGroup
	won := make([]int64, 3)
	for i, node := range []uint64{1, 2, 3} {
		wg.Add(1)
		go func(i int, node uint64) {
			defer wg.Done()
			co := txn.NewCoordinator(p.Client(),
				&cluster.TxnRouter{Node: c.Node(node), PD: p.Client()}, 10_000)
			for j := 0; j < attempts; j++ {
				t2, err := co.Begin(ctx)
				if err != nil {
					return
				}
				b, ok, err := t2.Get(ctx, k)
				if err != nil || !ok {
					continue
				}
				t2.Set(k, encBalance(decBalance(b)+1))
				// Aborts are expected: snapshot isolation refuses
				// conflicting writers, and refusing is not losing. Only what
				// reports SUCCESS has to be there at the end.
				was := decBalance(b)
				if cts, err := t2.Commit(ctx); err == nil {
					won[i]++
					logMu.Lock()
					log = append(log, success{node: node, startTS: t2.StartTS(),
						commitTS: cts, from: was, to: was + 1})
					logMu.Unlock()
				}
			}
		}(i, node)
	}
	wg.Wait()

	var committed int64
	for _, n := range won {
		committed += n
	}
	reader := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(c.LeaderID(1)), PD: p.Client()}, 10_000)
	rd, err := reader.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, ok, err := rd.Get(ctx, k)
	if err != nil || !ok {
		t.Fatalf("reading the counter: %v, found %v", err, ok)
	}
	got := decBalance(b)
	t.Logf("%v increments committed across three nodes, counter reads %d", won, got)
	if committed == 0 {
		t.Fatal("no increment committed; the test proved nothing")
	}
	if got != committed {
		t.Errorf("LOST UPDATES: the counter is %d after %d transactions "+
			"reported success — %d of them were read-modify-writes decided "+
			"against state another node had already moved on from",
			got, committed, committed-got)
		sort.Slice(log, func(i, j int) bool { return log[i].commitTS < log[j].commitTS })
		var prev int64 = -1
		for _, s := range log {
			flag := ""
			if prev >= 0 && s.from != prev {
				flag = "  <-- did not read the previous commit"
			}
			t.Logf("  node %d start %d commit %d: %d -> %d%s",
				s.node, s.startTS, s.commitTS, s.from, s.to, flag)
			prev = s.to
		}
	}
}

// diagnoseDrift finds the transaction whose write went missing.
//
// Every committed transfer recorded what it READ. Replayed in commit-timestamp
// order, each one's base must equal what the previous committed transfer on
// that key left behind — that is what snapshot isolation's write-write check
// is supposed to guarantee. The first transfer whose base disagrees is the
// lost update, and the transaction it failed to see is named beside it.
func diagnoseDrift(t *testing.T, c *Cluster, p *PDCluster,
	log []doneTransfer, ids []uint64, parts int) {
	t.Helper()
	sort.Slice(log, func(i, j int) bool { return log[i].commitTS < log[j].commitTS })
	// What the last committed transfer left on each key.
	left := map[uint64]int64{}
	lastBy := map[uint64]doneTransfer{}
	for _, id := range ids {
		left[id] = 1000
	}
	for _, d := range log {
		for _, side := range []struct {
			id   uint64
			was  int64
			then int64
		}{
			{d.from, d.fromWas, d.fromWas - d.amount},
			{d.to, d.toWas, d.toWas + d.amount},
		} {
			if side.was != left[side.id] {
				prev := lastBy[side.id]
				t.Errorf("LOST UPDATE on account %d: txn start %d commit %d read %d, "+
					"but the last commit on that key (start %d commit %d) left %d",
					side.id, d.startTS, d.commitTS, side.was,
					prev.startTS, prev.commitTS, left[side.id])
			}
			left[side.id] = side.then
			lastBy[side.id] = d
		}
	}
	var total int64
	for _, v := range left {
		total += v
	}
	t.Logf("replaying %d committed transfers in commit order gives a total of %d",
		len(log), total)
}

// GATE: the bank invariant, in process, with NO faults at all.
//
// This is test/chaos's conservation check with the nemesis removed and the
// process boundary removed: several coordinators, each on a DIFFERENT node,
// transferring between two accounts in one partition. The total must not
// move, whatever aborts along the way.
//
// It fails for the reason above. Prewrite's conflict check and CommitKeys'
// lock check are read-then-write closures simulated on the coordinator's own
// node, so two coordinators on two nodes both pass them for the same key and
// the second entry to apply overwrites the first's lock. A transaction whose
// lock is stomped after its primary committed loses that half of its writes,
// and every replica stores that loss identically.
func TestConcurrentCoordinatorsConserveTheTotal(t *testing.T) {
	// Both commit paths. One partition is commit1PC — a single Raft entry,
	// atomic on its own — and two is Percolator: a primary, a secondary in
	// another group, and a window between them where a torn transaction is
	// possible in a way 1PC simply cannot be.
	t.Run("one partition", func(t *testing.T) { conserveTotal(t, 1) })
	t.Run("two partitions", func(t *testing.T) { conserveTotal(t, 2) })
}

// doneTransfer is one committed transfer and the balances it read.
type doneTransfer struct {
	startTS, commitTS uint64
	from, to          uint64
	amount            int64
	fromWas, toWas    int64
}

func conserveTotal(t *testing.T, parts int) {
	c := Start(t, 3, parts)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatal(err)
	}
	for pid := 1; pid <= parts; pid++ {
		c.WaitForLeader(t, uint32(pid))
	}

	const (
		accounts = 8
		start    = int64(1000)
		perNode  = 120
	)
	// Spread across the whole keyspace, because PD routes by vertex-id
	// RANGE: ids packed at the bottom would all land in partition 1 and
	// every transfer would take the single-partition path, which is not the
	// path this exists to test.
	ids := make([]uint64, accounts)
	step := (^uint64(0)) / uint64(accounts)
	for i := range ids {
		ids[i] = uint64(i)*step + 1
	}

	seeder := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(c.LeaderID(1)), PD: p.Client()}, 10_000)
	for _, id := range ids {
		tx, err := seeder.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		tx.Set(key(id), encBalance(start))
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	var (
		logMu sync.Mutex
		log   []doneTransfer
	)

	transfer := func(co *txn.Coordinator, from, to uint64, amount int64) error {
		tx, err := co.Begin(ctx)
		if err != nil {
			return err
		}
		fb, ok, err := tx.Get(ctx, key(from))
		if err != nil {
			return err
		}
		if !ok {
			// Seeded before the workload starts, so this cannot happen —
			// and it must not be reported as a successful transfer if it
			// somehow does, or the count the total is checked against would
			// silently include transfers that never moved anything.
			return fmt.Errorf("account %d does not exist", from)
		}
		tb, ok, err := tx.Get(ctx, key(to))
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("account %d does not exist", to)
		}
		fw, tw := decBalance(fb), decBalance(tb)
		tx.Set(key(from), encBalance(fw-amount))
		tx.Set(key(to), encBalance(tw+amount))
		cts, err := tx.Commit(ctx)
		if err == nil {
			logMu.Lock()
			log = append(log, doneTransfer{startTS: tx.StartTS(), commitTS: cts,
				from: from, to: to, amount: amount, fromWas: fw, toWas: tw})
			logMu.Unlock()
		}
		return err
	}

	var wg sync.WaitGroup
	committed := make([]int, 3)
	for i, node := range []uint64{1, 2, 3} {
		wg.Add(1)
		go func(i int, node uint64) {
			defer wg.Done()
			co := txn.NewCoordinator(p.Client(),
				&cluster.TxnRouter{Node: c.Node(node), PD: p.Client()}, 10_000)
			for j := 0; j < perNode; j++ {
				from := ids[(i+j)%accounts]
				to := ids[(i+j+1)%accounts]
				// Aborts are expected and fine: snapshot isolation refuses
				// conflicting writers. Only what COMMITS has to conserve.
				if err := transfer(co, from, to, 1); err == nil {
					committed[i]++
				}
			}
		}(i, node)
	}
	wg.Wait()

	// Retried until the locks clear. An aborted 2PC leaves its primary lock
	// behind ON PURPOSE — Percolator cleans up lazily, and the coordinator
	// says so — and getResolving gives up after 8 attempts, roughly 360ms,
	// against a 10s lock TTL. So a reader arriving right after a contended
	// run legitimately meets a lock it cannot wait out in one transaction.
	// That is a liveness weakness worth its own fix; it is not what this
	// gate measures, and failing on it would hide the answer.
	reader := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(c.LeaderID(1)), PD: p.Client()}, 10_000)
	var (
		total    int64
		readErr  error
		attempts int
	)
	deadline := time.Now().Add(45 * time.Second)
	for {
		attempts++
		total, readErr = 0, nil
		rd, err := reader.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			b, ok, err := rd.Get(ctx, key(id))
			if err != nil {
				readErr = err
				break
			}
			if !ok {
				t.Fatalf("account %d vanished", id)
			}
			total += decBalance(b)
		}
		if readErr == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	if readErr != nil {
		t.Fatalf("the ledger could not be read after %d attempts: %v", attempts, readErr)
	}
	if attempts > 1 {
		t.Logf("the ledger read needed %d attempts to get past abandoned locks", attempts)
	}
	t.Logf("%v transfers committed across three nodes", committed)
	if want := int64(accounts) * start; total != want {
		if rd, err := reader.Begin(ctx); err == nil {
			for _, id := range ids {
				b, _, _ := rd.Get(ctx, key(id))
				t.Logf("  account %d: %d", id, decBalance(b))
			}
		}
		diagnoseDrift(t, c, p, log, ids, parts)
		t.Errorf("BANK INVARIANT VIOLATED with no faults: the total is %d, want %d "+
			"(drift %+d) — a transaction applied to only some of its keys",
			total, want, total-want)
	}
}

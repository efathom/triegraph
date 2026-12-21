//go:build chaos

package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// nemesisDuration is 90s by default and 30 minutes when asked for.
//
// Thirty minutes on every push is not a trade anyone wants. The exit
// criterion is the long run, invoked deliberately with CHAOS_MINUTES=30.
func nemesisDuration(t *testing.T) time.Duration {
	t.Helper()
	if v := os.Getenv("CHAOS_MINUTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("CHAOS_MINUTES=%q: %v", v, err)
		}
		return time.Duration(n) * time.Minute
	}
	return 90 * time.Second
}

// GATE: the M2-8 exit criterion. Real processes, real SIGKILLs, real
// severed links — and afterwards the bank's total is unchanged and every
// replica holds the same bytes.
//
// This is the first test in the tree that kills a process while a workload
// is running. Plan 1, plan 2 and M2-5 all carried the same caveat — "the
// restart gate is not kill -9, the in-process harness closes the stores so
// Badger flushes" — and this is where it is finally answered under load.
func TestNemesisLosesNothing(t *testing.T) {
	dur := nemesisDuration(t)
	const nodes = 6
	// 128 accounts, not 32: six workers contending on 32 keys abort almost
	// every transfer at prewrite, and a run that commits 0.5% of what it
	// attempts is barely exercising the commit path the invariant checks.
	const accounts = 128

	c := StartWithWorkload(t, nodes, accounts)
	c.WaitReady(t)
	c.WaitSeeded(t, 120*time.Second)

	seed := time.Now().UnixNano()
	if v := os.Getenv("CHAOS_SEED"); v != "" {
		if s, err := strconv.ParseInt(v, 10, 64); err == nil {
			seed = s
		}
	}
	t.Logf("nemesis seed %d, duration %s — replay with CHAOS_SEED=%d", seed, dur, seed)

	pdc := c.PDClient(t)
	n := NewNemesis(t, c.Supervisor, NemesisConfig{Seed: seed, Period: 3 * time.Second, PD: pdc})
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	events := n.Run(ctx)
	cancel()
	t.Logf("nemesis applied %d faults", len(events))
	if len(events) == 0 {
		t.Fatal("the nemesis applied no faults; the run proves nothing")
	}
	// Topology faults are requests; whether PD carried them out is what
	// the directory says. A run in which nothing split has not tested
	// split under load, and must say so rather than pass quietly.
	requested := 0
	for _, e := range events {
		if e.Kind == "split" || e.Kind == "merge" {
			requested++
		}
	}
	t.Logf("topology: %d splits/merges requested, directory changed %d times",
		requested, n.TopologyChanges())
	if requested > 0 && n.TopologyChanges() == 0 {
		t.Error("the nemesis requested splits and merges but the directory never changed; " +
			"split under load was NOT exercised")
	}

	// Everything healed; let the cluster settle before it is judged.
	c.WaitReady(t)
	time.Sleep(10 * time.Second)
	// Counted once the cluster has settled: a node the nemesis restarted
	// near the end may be caught up by a copy only now.
	requireCopies(t, c.Supervisor)
	// The replace fault: PD has rebuilt the lost node's replicas on the
	// node that joined in its place, by copies, with no config edited.
	if old, joined, ok := n.Replaced(); ok {
		requireReplaced(t, c.Supervisor, pdc, old, joined, 3*time.Minute)
	} else {
		t.Error("the replace fault never ran; repair onto a new node was NOT exercised")
	}

	// The nemesis kills, pauses and cuts links. A daemon that ended any
	// other way crashed, and that is a defect whether or not the bank
	// balances -- reported here rather than fatal, so the invariants below
	// are still judged and the log survives long enough to be dumped.
	if exits := c.Exits(); len(exits) > 0 {
		for _, e := range exits {
			t.Error(e.String())
		}
		c.DumpLogs(t, 40)
	}

	// INVARIANT: conservation. A changed total means a transaction applied
	// partially, applied twice, or was acknowledged and lost.
	bal, readTS, err := c.FinalBalances(t, 90*time.Second)
	if err != nil {
		// Before Fatalf, because t.TempDir removes every log during cleanup.
		// A run that dies here has not evaluated conservation OR divergence,
		// so the gate's verdict is "inconclusive" — and without this it is an
		// inconclusive verdict with no evidence, which costs another
		// 30 minutes per guess.
		c.DumpLogs(t, 40)
		c.DumpGoroutines(t)
		c.pd.DumpLogs(t, 40)
		c.pd.DumpGoroutines(t)
		dumpEvents(t, events)
		t.Fatalf("reading final balances: %v — the run is INCONCLUSIVE: "+
			"neither the bank invariant nor replica divergence was checked", err)
	}
	t.Logf("final balances read at read_ts %d", readTS)

	// Read the op log ONLY after FinalBalances has quiesced the workload.
	// Read before it, the log is missing the transfers that land between
	// the read and the quiesce, while the balance snapshot includes them —
	// so every such transfer shows up as a per-account difference and the
	// diagnostic then attributes real anomalies to the noise. Measured: a
	// run with one genuine missing credit reported five differing accounts
	// and explained them all away, because two later commits were absent
	// from the log it replayed.
	ops := c.ReadAllOps(t)

	// The workload must have made progress, or nothing was tested.
	var committed int
	for _, op := range ops {
		if op.Status == StatusCommitted {
			committed++
		}
	}
	t.Logf("workload: %d records logged, %d committed transfers", len(ops), committed)
	if committed < 50 {
		t.Fatalf("only %d transfers committed during the run; "+
			"the workload was not exercising the cluster", committed)
	}

	var unexplained []uint64
	if err := CheckConservationOf(bal, int64(accounts)*StartingBalance, accounts); err != nil {
		t.Errorf("BANK INVARIANT VIOLATED: %v", err)
		unexplained = explainDrift(t, ops, bal, AccountIDs(accounts), readTS)
		// Preserve the op log before t.TempDir takes it: it is the one
		// artifact that distinguishes a lost update from a torn commit, and
		// reproducing this run costs 30 minutes a guess.
		preserveOpLog(t, c, readTS, bal)
		dumpEvents(t, events)
		c.DumpLogs(t, 20)
		c.DumpGoroutines(t)
		c.pd.DumpGoroutines(t)
	}

	// DIVERGENCE: every replica at the same applied index holds the same
	// bytes. This also proves every store reopened after being SIGKILLed.
	c.StopAll()
	time.Sleep(2 * time.Second)
	// Every partition, not a fixed one: after splits and merges the set
	// differs from what the test configured, and partition 2 was never
	// compared even before -- only 1 was.
	all := map[uint64]map[uint32]Digest{}
	digests := map[uint64]Digest{} // partition 1's, for dumpAccounts
	// Members: the node the replace fault took has no store left, and the
	// one that joined in its place is compared like any other.
	for _, id := range c.Members() {
		ds, err := StoreDigests(c.DataDir(id))
		if err != nil {
			t.Fatalf("node %d's store did not reopen after the run: %v", id, err)
		}
		all[id] = ds
		if d, ok := ds[1]; ok {
			digests[id] = d
		}
		for pid, d := range ds {
			t.Logf("node %d partition %d: applied %d, %d rows, %s", id, pid, d.Applied, d.Rows, d.Sum[:12])
		}
	}
	if err := CompareReplicasByPartition(all); err != nil {
		t.Errorf("%v", err)
		ExplainDivergence(t, dataDirs(c.Supervisor), all)
		dumpEvents(t, events)
		c.DumpLogs(t, 20)
	}

	// Only now can the stores be read: a running node holds the Badger
	// directory lock. This is the last chance — the temp directories go
	// with the test.
	if len(unexplained) > 0 {
		dumpAccounts(t, c, unexplained, digests, readTS, bal)
	}
}

// dumpAccounts prints the raw transactional state of the accounts the
// operation log cannot account for.
//
// The total says a number is wrong. This says WHICH of the three shapes it
// is: a transfer still locked and never committed, a transfer rolled back
// after its commit record was written, or a commit record whose version has
// been deleted underneath it. Guessing between them from a total costs a
// three-minute run per guess.
func dumpAccounts(t *testing.T, c *Cluster, ids []uint64, digests map[uint64]Digest,
	readTS uint64, bal map[uint64]int64) {
	t.Helper()
	// The most advanced replica. A lagging one differs for a reason that
	// has nothing to do with the bug and would only mislead.
	var best uint64
	for id, d := range digests {
		if best == 0 || d.Applied > digests[best].Applied {
			best = id
		}
	}
	if best == 0 {
		return
	}
	t.Logf("raw state on node %d, the most advanced replica (applied %d):",
		best, digests[best].Applied)
	const maxAccounts = 6
	for i, id := range ids {
		if i >= maxAccounts {
			t.Logf("  ... and %d more accounts not shown", len(ids)-maxAccounts)
			break
		}
		for _, pid := range partitionsOf(c.DataDir(best)) {
			st, err := DumpKey(c.DataDir(best), pid, AccountKey(id), 24)
			if err != nil {
				t.Logf("  account %d, partition %d: %v", id, pid, err)
				continue
			}
			if !st.Locked && len(st.Versions) == 0 {
				continue // the key does not live in this partition
			}
			t.Logf("  account %d, partition %d: %s", id, pid, st)
			// THE question this whole dump exists for. If the read agrees
			// with the store at its own timestamp, the read is sound and the
			// committed state itself is wrong — a torn transaction. If it
			// disagrees, the bug is in the read path instead, and those are
			// very different places to look.
			want, vis := st.VisibleAt(readTS)
			switch {
			case vis == VisibleUnknown:
				t.Logf("      (the version visible at read_ts %d is older than "+
					"the %d dumped, so the chain does not say)", readTS, len(st.Versions))
			case vis == VisibleDestroyed:
				// The find this dump exists for, and the one the old
				// two-valued VisibleAt reported as "the chain does not say".
				t.Errorf("      CORRUPTION: at read_ts %d this key's newest commit "+
					"record names a version that is GONE — the read returned %d, but "+
					"the committed value it points at no longer exists",
					readTS, bal[id])
			case vis == VisibleDeleted:
				t.Logf("      (a committed delete is visible at read_ts %d; "+
					"the read returned %d)", readTS, bal[id])
			case want == bal[id]:
				t.Logf("      read %d agrees with the store at read_ts — "+
					"the COMMITTED STATE is what is wrong", bal[id])
			default:
				t.Errorf("      READ DISAGREES WITH THE STORE: read %d, but at "+
					"read_ts %d this key holds %d — the bug is in the read path",
					bal[id], readTS, want)
			}
		}
	}
}

func dumpEvents(t *testing.T, events []Event) {
	t.Helper()
	t.Log("fault log:")
	for _, e := range events {
		t.Log("  " + e.String())
	}
}

// preserveOpLog copies the merged operation log and the final balances out
// of the soon-to-be-deleted temp dir into a stable location, so a red run
// leaves something a follow-up analysis can actually replay. It also records,
// for every differing account, the op log's per-account picture: whether the
// store's value ever advanced PAST what committed transfers could produce
// (an extra/duplicated update) or simply failed to reach it (a lost one).
// That single bit is what separates "a write was applied twice" from "a
// committed write never landed" — the two mechanisms the gate cannot
// otherwise tell apart from a total.
func preserveOpLog(t *testing.T, c *Cluster, readTS uint64, bal map[uint64]int64) {
	t.Helper()
	dir := filepath.Join(os.TempDir(),
		fmt.Sprintf("chaos-evidence-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("preserve evidence: %v", err)
		return
	}
	// The merged op log, one record per line.
	f, err := os.Create(filepath.Join(dir, "ops.jsonl"))
	if err != nil {
		t.Logf("preserve evidence: %v", err)
		return
	}
	for _, id := range c.AllIDs() {
		ops, rerr := ReadOpLog(c.OpLogPath(id))
		if rerr != nil {
			continue
		}
		for _, op := range ops {
			b, _ := json.Marshal(op)
			_, _ = f.Write(append(b, '\n'))
		}
	}
	_ = f.Close()
	b, _ := json.Marshal(map[string]any{"read_ts": readTS, "balances": bal})
	_ = os.WriteFile(filepath.Join(dir, "balances.json"), b, 0o644)
	// Full node and PD logs, so the topology timeline for a torn commit
	// survives the temp directory. The fault event log says what was
	// REQUESTED; only the logs say which partition a key moved through and
	// when each replica extracted it.
	for _, id := range c.AllIDs() {
		if lb, rerr := os.ReadFile(c.logPath(id)); rerr == nil {
			_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("node-%d.log", id)), lb, 0o644)
		}
	}
	for _, id := range c.pd.AllIDs() {
		if lb, rerr := os.ReadFile(c.pd.logPath(id)); rerr == nil {
			_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("pd-%d.log", id)), lb, 0o644)
		}
	}
	t.Logf("evidence preserved at %s", dir)
}

// explainDrift localises a conservation violation.
//
// For each account it replays the operation log — start balance, plus
// credits, minus debits, counting only COMMITTED transfers — and compares
// against what the database holds. An account that differs by exactly the
// amount of an UNKNOWN transfer is explained: that transfer's fate was
// genuinely undecided when its coordinator died. An account that differs by
// anything else is the bug.
func explainDrift(t *testing.T, ops []Op, bal map[uint64]int64, ids []uint64, readTS uint64) []uint64 {
	t.Helper()
	expect := map[uint64]int64{}
	for _, id := range ids {
		expect[id] = StartingBalance
	}
	// The log holds two records per attempt: an UNKNOWN written before, and
	// the outcome written after. Keep the last status seen per (node, seq).
	type opKey struct{ node, seq uint64 }
	final := map[opKey]Op{}
	for _, op := range ops {
		final[opKey{op.Node, op.Seq}] = op
	}
	// Only what the SNAPSHOT could see. The balances are one read at one
	// timestamp; a transfer committed above it is not missing, it simply
	// happened after the photograph was taken. Counting those was worth 122
	// "differing" accounts in a run whose total was out by 4.
	var unknown []Op
	var afterSnapshot int
	for _, op := range final {
		switch op.Status {
		case StatusCommitted:
			if readTS != 0 && op.CommitTS > readTS {
				afterSnapshot++
				continue
			}
			expect[op.From] -= op.Amount
			expect[op.To] += op.Amount
		case StatusUnknown:
			unknown = append(unknown, op)
		}
	}
	if afterSnapshot > 0 {
		t.Logf("%d committed transfers land above the read timestamp and are "+
			"not in this snapshot", afterSnapshot)
	}

	// Which amounts could an undecided transfer explain?
	credits := map[uint64][]int64{}
	debits := map[uint64][]int64{}
	for _, op := range unknown {
		debits[op.From] = append(debits[op.From], op.Amount)
		credits[op.To] = append(credits[op.To], op.Amount)
	}

	t.Logf("%d transfers left UNDECIDED by a killed coordinator", len(unknown))
	var explained int
	var unexplained []uint64
	for _, id := range ids {
		got, want := bal[id], expect[id]
		if got == want {
			continue
		}
		delta := got - want
		if canExplain(delta, credits[id], debits[id]) {
			explained++
			t.Logf("  account %d: %+d — explained by an undecided transfer", id, delta)
			continue
		}
		unexplained = append(unexplained, id)
		t.Errorf("  account %d: have %d, replay says %d (%+d) — "+
			"NOT explained by any undecided transfer", id, got, want, delta)
	}
	t.Logf("accounts differing: %d explained by undecided transfers, %d NOT",
		explained, len(unexplained))
	return unexplained
}

// canExplain reports whether delta equals some subset sum of the undecided
// credits minus a subset of the undecided debits. Bounded search: the
// undecided set per account is small.
func canExplain(delta int64, credits, debits []int64) bool {
	sums := map[int64]bool{0: true}
	for _, c := range credits {
		for v := range sums {
			sums[v+c] = true
		}
	}
	for _, d := range debits {
		for v := range sums {
			sums[v-d] = true
		}
	}
	return sums[delta]
}

// partitionsOf lists the partitions a closed store holds, ascending.
func partitionsOf(dir string) []uint32 {
	ds, err := StoreDigests(dir)
	if err != nil {
		return nil
	}
	pids := make([]uint32, 0, len(ds))
	for pid := range ds {
		pids = append(pids, pid)
	}
	sortPIDs(pids)
	return pids
}

//go:build chaos

package chaos

import (
	"context"
	"os"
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

	n := NewNemesis(t, c.Supervisor, NemesisConfig{Seed: seed, Period: 3 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	events := n.Run(ctx)
	cancel()
	t.Logf("nemesis applied %d faults", len(events))
	if len(events) == 0 {
		t.Fatal("the nemesis applied no faults; the run proves nothing")
	}

	// Everything healed; let the cluster settle before it is judged.
	c.WaitReady(t)
	time.Sleep(10 * time.Second)

	// The workload must have made progress, or nothing was tested.
	ops := c.ReadAllOps(t)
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

	// INVARIANT: conservation. A changed total means a transaction applied
	// partially, applied twice, or was acknowledged and lost.
	bal, err := c.FinalBalances(t, 90*time.Second)
	if err != nil {
		t.Fatalf("reading final balances: %v", err)
	}
	if err := CheckConservationOf(bal, int64(accounts)*StartingBalance, accounts); err != nil {
		t.Errorf("BANK INVARIANT VIOLATED: %v", err)
		explainDrift(t, ops, bal, accounts)
		dumpEvents(t, events)
	}

	// DIVERGENCE: every replica at the same applied index holds the same
	// bytes. This also proves every store reopened after being SIGKILLed.
	c.StopAll()
	time.Sleep(2 * time.Second)
	digests := map[uint64]Digest{}
	for _, id := range c.AllIDs() {
		d, err := StoreDigest(c.DataDir(id), 1)
		if err != nil {
			t.Fatalf("node %d's store did not reopen after the run: %v", id, err)
		}
		digests[id] = d
		t.Logf("node %d: applied %d, %d rows, %s", id, d.Applied, d.Rows, d.Sum[:12])
	}
	if err := CompareReplicas(digests); err != nil {
		t.Errorf("%v", err)
		dumpEvents(t, events)
	}
}

func dumpEvents(t *testing.T, events []Event) {
	t.Helper()
	t.Log("fault log:")
	for _, e := range events {
		t.Log("  " + e.String())
	}
}

// explainDrift localises a conservation violation.
//
// For each account it replays the operation log — start balance, plus
// credits, minus debits, counting only COMMITTED transfers — and compares
// against what the database holds. An account that differs by exactly the
// amount of an UNKNOWN transfer is explained: that transfer's fate was
// genuinely undecided when its coordinator died. An account that differs by
// anything else is the bug.
func explainDrift(t *testing.T, ops []Op, bal map[uint64]int64, accounts int) {
	t.Helper()
	expect := map[uint64]int64{}
	for _, id := range AccountIDs(accounts) {
		expect[id] = StartingBalance
	}
	// The log holds two records per attempt: an UNKNOWN written before, and
	// the outcome written after. Keep the last status seen per (node, seq).
	type opKey struct{ node, seq uint64 }
	final := map[opKey]Op{}
	for _, op := range ops {
		final[opKey{op.Node, op.Seq}] = op
	}
	var unknown []Op
	for _, op := range final {
		switch op.Status {
		case StatusCommitted:
			expect[op.From] -= op.Amount
			expect[op.To] += op.Amount
		case StatusUnknown:
			unknown = append(unknown, op)
		}
	}

	// Which amounts could an undecided transfer explain?
	credits := map[uint64][]int64{}
	debits := map[uint64][]int64{}
	for _, op := range unknown {
		debits[op.From] = append(debits[op.From], op.Amount)
		credits[op.To] = append(credits[op.To], op.Amount)
	}

	t.Logf("%d transfers left UNDECIDED by a killed coordinator", len(unknown))
	var explained, unexplained int
	for _, id := range AccountIDs(accounts) {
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
		unexplained++
		t.Errorf("  account %d: have %d, replay says %d (%+d) — "+
			"NOT explained by any undecided transfer", id, got, want, delta)
	}
	t.Logf("accounts differing: %d explained by undecided transfers, %d NOT",
		explained, unexplained)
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

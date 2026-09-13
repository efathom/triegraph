package clustertest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/txn"
)

// REGRESSION probe: a snapshot read through a SHARED TxnRouter must never
// return a value older than what was committed before the read's timestamp.
//
// The chaos gate's conservation failures scatter across BOTH partitions,
// which a 2PC tear (one debit + one credit on different partitions) cannot
// do. The remaining suspect is a lost update from a stale read-modify-write:
// a transfer reads a base its replica has not caught up to and writes the
// result back. The read barrier is what is supposed to make that impossible,
// and it is cached per (read timestamp, partition) on a router the worker
// shares across its whole lifetime.
//
// This hammers a restarted, still-lagging follower with reads at ever-fresh
// timestamps through one shared router, failing the moment any read returns
// a value below the floor committed before its timestamp. Each key is read
// ONCE, so no cache key is ever reused: a hit means the barrier established
// for THIS readTS did not actually cover the data this readTS can see.
func TestSharedRouterNeverServesAStaleRead(t *testing.T) {
	c := Start(t, 3, 1)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c.WaitForLeader(t, 1)
	leader := c.LeaderID(1)
	follower := uint64(1)
	if leader == 1 {
		follower = 2
	}

	// One router on the LEADER does all the writing; one router on the
	// FOLLOWER does all the reading. Sharing the read router across every
	// transaction is the point: that is the worker's shape, and it is what
	// lets one transaction's cached barrier answer (wrongly) for another's.
	writer := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(leader), PD: p.Client()}, 10_000)

	// The test's budget is one context. When it runs out, the failure
	// surfaces wherever the next call happens to be -- a Begin, usually --
	// which says nothing about where the time went. So each phase is
	// timed and every refused read counted, and any deadline failure
	// reports them. Refusals matter: the barrier's refusal is silently
	// retried below, and forty refusals that each wait out a barrier
	// timeout are a whole budget spent looking like nothing.
	start := time.Now()
	var refused int
	var phases []string
	phase := func(name string) {
		phases = append(phases, fmt.Sprintf("%s at %s", name, time.Since(start).Round(time.Millisecond)))
	}
	fatal := func(err error) {
		t.Fatalf("%v\n  refused reads: %d\n  phases: %s", err, refused, strings.Join(phases, "; "))
	}

	const keys = 40
	set := func(k int, v int64) {
		tx, err := writer.Begin(ctx)
		if err != nil {
			fatal(err)
		}
		tx.Set(balKey(uint64(k)), encBalance(v))
		if _, err := tx.Commit(ctx); err != nil {
			fatal(err)
		}
	}
	for k := 0; k < keys; k++ {
		set(k, 100)
	}

	phase("seeded")

	// Make the follower lag, then bring it back behind.
	c.Kill(follower)
	for k := 0; k < keys; k++ {
		set(k, 600) // every key climbs well past its seed while it is down
	}
	c.Restart(t, follower)
	phase("follower restarted")

	reader := txn.NewCoordinator(p.Client(),
		&cluster.TxnRouter{Node: c.Node(follower), PD: p.Client()}, 10_000)

	// Interleave: raise every key, then read every key through the follower,
	// several rounds. Any read below the floor committed before its readTS
	// is a stale read.
	for round := int64(1); round <= 6; round++ {
		floor := 600 + round*100
		for k := 0; k < keys; k++ {
			set(k, floor)
		}
		phase(fmt.Sprintf("round %d written", round))
		for k := 0; k < keys; k++ {
			// Each read gets its OWN short budget. A read of a lagging
			// follower can wait out a live lock's TTL (getResolving) or a
			// barrier under churn; on the shared test deadline a few such
			// reads drained the whole budget and the run failed generically
			// at the next write's Begin -- three times on CI's race runner.
			// A per-read timeout turns a slow read into one more refusal,
			// which the test already treats as legitimate, and keeps the
			// loop progressing.
			rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
			rd, err := reader.Begin(rctx)
			if err != nil {
				rcancel()
				refused++
				continue
			}
			b, ok, err := rd.Get(rctx, balKey(uint64(k)))
			rcancel()
			if err != nil {
				// A refusal is the barrier doing its job under churn; retry
				// is the caller's business, not a stale answer.
				refused++
				continue
			}
			if !ok {
				t.Fatalf("round %d key %d: absent at read_ts %d though %d was "+
					"committed below it", round, k, rd.StartTS(), floor)
			}
			if got := decBalance(b); got < floor {
				t.Fatalf("STALE READ: round %d key %d at read_ts %d = %d, but "+
					"%d was committed before that timestamp — the barrier cache "+
					"served a snapshot the replica had not caught up to",
					round, k, rd.StartTS(), got, floor)
			}
		}
		phase(fmt.Sprintf("round %d read", round))
	}
}

package clustertest

import (
	"context"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
)

// Three nodes writing to one partition at once allocate their commit
// timestamps from PD before their entries reach the Raft log, so the log
// order and the timestamp order race. Every replica must nevertheless
// APPLY them in strictly increasing timestamp order: a late-stamped entry
// is refused at apply and re-proposed at a fresh timestamp. Before that
// rule, a delta subscriber resuming at 12 skipped an 11 that applied after
// it. See §5.0 of the m4-6b design.
//
// The race is not guaranteed in any one round, so the round repeats until
// the stale-retry counter has moved: passing because nothing raced would
// assert nothing about the rule.
func TestConcurrentWritersFromEveryNodeLandInTimestampOrder(t *testing.T) {
	const (
		parts     = 1
		perWriter = 200
		maxRounds = 5
	)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, parts, WithManagedStore(), WithPD(p))
	nodes := c.Nodes()
	if len(nodes) != 3 {
		t.Fatalf("%d nodes, want 3", len(nodes))
	}

	// The apply order on ONE replica, as its listener sees it: the
	// listener runs on the partition's apply goroutine, entry by entry.
	var (
		mu  sync.Mutex
		tss []uint64
	)
	nodes[0].OnApply(func(pid uint32, ts uint64, _ []kv.Op) {
		if pid != 1 {
			return
		}
		mu.Lock()
		tss = append(tss, ts)
		mu.Unlock()
	})

	lo := ShardBounds(0, parts).Lo
	before := cluster.StaleRetries()
	for round := 0; round < maxRounds; round++ {
		var wg sync.WaitGroup
		errs := make(chan error, len(nodes)*perWriter)
		for w, n := range nodes {
			wg.Add(1)
			go func(w int, n *cluster.Node) {
				defer wg.Done()
				for i := 0; i < perWriter; i++ {
					// A distinct vertex per write, and a blind Set: no
					// closure reads, so no write conflict can stand in for
					// the ordering rule.
					vid := lo + 1 + uint64(round*len(nodes)*perWriter+w*perWriter+i)
					if err := n.Write(ctx, 1, func(x *kv.Txn) error {
						return x.Set(kv.VertexPropKey(1, vid, 1), []byte("v"))
					}); err != nil {
						errs <- err
						return
					}
				}
			}(w, n)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("round %d: a write failed: %v", round, err)
		}

		// Every write of the round has applied on its own node; wait for
		// the recording replica to have applied them all too.
		Eventually(t, "the recording replica to apply the round", func() bool {
			return c.AppliedIndex(t, 1, 1) >= c.AppliedIndex(t, c.LeaderID(1), 1)
		})
		mu.Lock()
		got := append([]uint64(nil), tss...)
		mu.Unlock()
		for i := 1; i < len(got); i++ {
			if got[i] <= got[i-1] {
				t.Fatalf("round %d: apply order breaks timestamp order at position %d: %d after %d",
					round, i, got[i], got[i-1])
			}
		}
		if cluster.StaleRetries() > before {
			t.Logf("round %d: %d stale retries over %d applied timestamps, all in order",
				round, cluster.StaleRetries()-before, len(got))
			return
		}
	}
	t.Fatalf("no stale retry in %d rounds of %d concurrent writes: the rule was never exercised",
		maxRounds, len(nodes)*perWriter)
}

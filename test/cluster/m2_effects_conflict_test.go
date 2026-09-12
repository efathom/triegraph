package clustertest

import (
	"context"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// GATE: read-then-write closures are sound across NODES, not only within
// one. Every node of the cluster allocates vertex ids as fast as it can,
// through Node.Write on its own copy; every id must be distinct.
//
// Node.Write simulates its closure on the proposing node and ships the
// effects. Its per-partition latch excludes writers on that node; nothing
// excluded writers on the others, so two nodes reading the counter at n
// both proposed n+1 and both batches landed -- one vertex id, twice. This
// was known and stated on Node.Write while nothing in the tree wrote
// vertices from two nodes. The batch now carries what the closure read,
// every replica checks it at apply time, and the loser re-runs.
func TestVertexIDsAreDistinctAcrossNodes(t *testing.T) {
	c := Start(t, 3, 1)
	c.WaitForLeader(t, 1)

	const perNode = 150
	var (
		mu   sync.Mutex
		seen = map[uint64][]uint64{} // vid -> nodes that got it
		wg   sync.WaitGroup
	)
	for _, n := range c.Nodes() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perNode; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				vid, err := n.NextVertexID(ctx, 1)
				cancel()
				if err != nil {
					t.Errorf("node %d: NextVertexID: %v", n.ID(), err)
					return
				}
				mu.Lock()
				seen[vid] = append(seen[vid], n.ID())
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	dups := 0
	for vid, nodes := range seen {
		if len(nodes) > 1 {
			dups++
			if dups <= 5 {
				t.Errorf("vertex id %d was handed out %d times, by nodes %v", vid, len(nodes), nodes)
			}
		}
	}
	if dups > 0 {
		t.Fatalf("%d vertex ids were allocated more than once across %d allocations", dups, 3*perNode)
	}
	if len(seen) != 3*perNode {
		t.Fatalf("%d distinct ids for %d allocations", len(seen), 3*perNode)
	}
}

// The same, for a closure that SCANS before it writes: MERGE's shape. Every
// node runs "if no vertex carries label 7, create one" at once; exactly one
// must exist afterwards. A point-read check cannot see this -- the closure
// read nothing that existed -- which is why scans are recorded as a range
// with a hash over what they visited.
func TestAMergeShapedWriteIsSoundAcrossNodes(t *testing.T) {
	c := Start(t, 3, 1)
	c.WaitForLeader(t, 1)

	const label = uint16(7)
	var wg sync.WaitGroup
	created := make(chan uint64, 64)
	for _, n := range c.Nodes() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				var made uint64
				var didMake bool
				err := n.Write(ctx, 1, func(x *kv.Txn) error {
					didMake = false // re-run on a conflict: only the last run counts
					if _, found, err := x.FirstLabelVertex(1, []uint16{label}); err != nil || found {
						return err
					}
					r, err := n.Range(1)
					if err != nil {
						return err
					}
					vid, err := x.NextVertexIDIn(1, r)
					if err != nil {
						return err
					}
					made, didMake = vid, true
					return x.CreateVertex(1, vid, []uint16{label})
				})
				cancel()
				if err != nil {
					t.Errorf("node %d: %v", n.ID(), err)
					return
				}
				if didMake {
					created <- made
				}
			}
		}()
	}
	wg.Wait()
	close(created)
	var vids []uint64
	for v := range created {
		vids = append(vids, v)
	}
	if len(vids) != 1 {
		t.Fatalf("%d vertices were created for one MERGE across 3 nodes x 5 attempts: %v", len(vids), vids)
	}
}

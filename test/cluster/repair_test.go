package clustertest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/pd"
	"triegraph/internal/testkit"
)

// A store dies for good and PD repairs every partition it held onto a
// store that no configuration names, by the sequence every add takes: a
// placeholder, a learner, a copy, then a vote, and only then is the dead
// voter removed. No voter is ever an unfilled placeholder: an empty
// replica that votes can elect a leader that has none of the data.
func TestRepairOntoAnUnconfiguredNode(t *testing.T) {
	const (
		parts         = 2
		dead, joiner  = uint64(2), uint64(4)
		heartbeat     = 200 * time.Millisecond
		repairTimeout = 90 * time.Second
	)
	p := StartPD(t, 1, func(cfg *pd.Config) {
		// A store silent for 5s is down, so the repair starts within the
		// test; sizing is off, or PD would merge the tiny partitions.
		cfg.Timeouts = pd.Timeouts{Disconnect: time.Second, Down: 5 * time.Second}
		cfg.Sizing.NoSplit, cfg.Sizing.NoMerge = true, true
	})
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
			t.Fatal(err)
		}
	}
	c := Start(t, 3, parts, WithPD(p), WithHeartbeat(heartbeat))
	// writeN numbers vertices from 1, inside partition 1's range alone;
	// partition 2 is repaired empty.
	writeN(t, c, 1, 50)
	openUnconfigured(t, c, joiner)
	live := []*cluster.Node{c.Node(1), c.Node(3), c.Node(joiner)}
	c.Kill(dead)

	// Sampled every heartbeat until the test ends: a store's replica that
	// votes while it is a placeholder, in raft's configuration on any live
	// node or in PD's directory.
	var (
		mu         sync.Mutex
		violations []string
	)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(heartbeat)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			var seen []string
			for _, pid := range c.Partitions() {
				if !live[2].IsPlaceholder(pid) {
					continue
				}
				for _, n := range live {
					if vs, err := n.Voters(pid); err == nil && slices.Contains(vs, joiner) {
						seen = append(seen, fmt.Sprintf("node %d's configuration of partition %d has placeholder %d voting", n.ID(), pid, joiner))
					}
				}
			}
			dctx, dcancel := context.WithTimeout(ctx, time.Second)
			d, err := p.Client().Directory(dctx)
			dcancel()
			if err == nil {
				if st, ok := d.Stores[joiner]; ok {
					for _, pid := range st.Placeholders {
						if d.Partitions[pid].HasVoter(joiner) {
							seen = append(seen, fmt.Sprintf("PD's directory has placeholder %d voting in partition %d", joiner, pid))
						}
					}
				}
			}
			if len(seen) > 0 {
				mu.Lock()
				violations = append(violations, seen...)
				mu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	want := []uint64{1, 3, joiner}
	testkit.WaitFor(t, repairTimeout, func() bool {
		for _, pid := range c.Partitions() {
			lead := c.Leader(pid)
			if lead == nil || live[2].IsPlaceholder(pid) || !live[2].Hosts(pid) {
				return false
			}
			vs, err := lead.Voters(pid)
			if err != nil {
				return false
			}
			slices.Sort(vs)
			if !slices.Equal(vs, want) {
				return false
			}
		}
		return true
	}, "every partition to have voters %v", want)

	for _, pid := range c.Partitions() {
		lead := c.LeaderID(pid)
		testkit.Converge(t, 60*time.Second, []uint64{lead, joiner}, func(id uint64) (string, error) {
			d, _, err := digest(c.Node(id), pid)
			return d, err
		}, "node %d's rows of partition %d to equal the leader's", joiner, pid)
	}
	cancel()
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	for _, v := range violations {
		t.Error(v)
	}
}

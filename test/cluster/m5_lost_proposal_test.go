package clustertest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/cluster"
)

// A leader's death loses the proposals it had accepted and not committed,
// with no error to anyone. A vertex-id allocation is such a proposal, and
// a Bolt session's context has no deadline: a CREATE caught by a failover
// waited for ever, holding the partition's write latch, so every CREATE
// after it on that node waited for ever too.
func TestIdAllocationSurvivesALeaderKill(t *testing.T) {
	p := StartPD(t, 1)
	c := Start(t, 3, 1, WithManagedStore(), WithPD(p))
	c.WaitForLeader(t, 1)

	for round := range 3 {
		lead := c.LeaderID(1)
		var follower *cluster.Node
		for _, n := range c.Nodes() {
			if n.ID() != lead {
				follower = n
			}
		}
		// No deadline, as a session's.
		ctx, cancel := context.WithCancel(context.Background())
		var (
			wg   sync.WaitGroup
			mu   sync.Mutex
			stop atomic.Bool
			done atomic.Int64
			seen = map[uint64]bool{}
		)
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					id, err := follower.NextVertexID(ctx, 1)
					if err != nil {
						time.Sleep(10 * time.Millisecond)
						continue
					}
					mu.Lock()
					if seen[id] {
						t.Errorf("id %d handed out twice", id)
					}
					seen[id] = true
					mu.Unlock()
					done.Add(1)
				}
			}()
		}
		Eventually(t, "allocations to flow", func() bool { return done.Load() > 20 })
		c.Kill(lead)
		c.WaitForLeader(t, 1)
		after := done.Load()
		deadline := time.Now().Add(20 * time.Second)
		for done.Load() < after+20 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		got := done.Load() - after
		stop.Store(true)
		idle := make(chan struct{})
		go func() { wg.Wait(); close(idle) }()
		select {
		case <-idle:
		case <-time.After(20 * time.Second):
			t.Errorf("round %d: an allocation is still waiting 20s after the failover", round)
		}
		cancel()
		<-idle
		if got < 20 {
			t.Fatalf("round %d: %d allocations in the 20s after the leader was killed", round, got)
		}
		c.Restart(t, lead)
		c.WaitForLeader(t, 1)
	}
}

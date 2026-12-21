package clustertest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/testkit"
)

// stuckAcceptor runs the merge that stops an acceptor replica on its
// donor (docs/snapshots.md once listed it as a known limitation): a
// follower of both partitions is down while the donor's log moves past
// it and partition 2 is merged into partition 1. Back up, its donor can
// be caught up only by a copy, which it is never sent (its copies are
// refused), so its acceptor, reaching the merge entry from its log,
// waits for the donor and stops. It returns the cluster, its PD and the
// stuck node. With extra, an empty store PD can add to is opened too.
func stuckAcceptor(t *testing.T, extra bool) (*Cluster, *PDCluster, uint64) {
	t.Helper()
	const heartbeat = 200 * time.Millisecond
	p := StartPD(t, 1, func(cfg *pd.Config) {
		// Down far later than the node is down for, so PD replaces the
		// stopped replica, not a store that was gone for a while; sizing
		// off, or PD would merge the tiny partitions itself.
		cfg.Timeouts = pd.Timeouts{Disconnect: time.Second, Down: time.Minute}
		cfg.Sizing.NoSplit, cfg.Sizing.NoMerge = true, true
	})
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := p.Client().Bootstrap(ctx, bootstrapFor(2)); err != nil {
			t.Fatal(err)
		}
	}
	c := Start(t, 3, 2, WithPD(p), WithHeartbeat(heartbeat))
	if extra {
		openUnconfigured(t, c, 4)
	}
	writeN(t, c, 1, 10)
	writeDonor(t, c, 0, 10)

	var victim uint64
	for id := uint64(1); id <= 3; id++ {
		if id != c.LeaderID(1) && id != c.LeaderID(2) {
			victim = id
			break
		}
	}
	// The donor's leader's index, which the stopped node's log cannot be
	// past.
	stoppedAt := c.AppliedIndex(t, c.LeaderID(2), 2)
	c.Kill(victim)
	// Rows into the donor, enough that its log is truncated past the
	// stopped node: only a copy can catch its donor up now.
	writeDonor(t, c, 10, 30)
	testkit.WaitFor(t, time.Minute, func() bool {
		lead := c.LeaderID(2)
		return lead != 0 && c.FirstIndex(t, lead, 2) > stoppedAt+1
	}, "the donor's log to be truncated past node %d", victim)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatalf("merge 2 into 1: %v", err)
	}

	c.Configure(victim, func(cfg *cluster.Config) {
		cfg.MergeDonorWait = time.Second
		cfg.ReceiveCopyHook = func(pid uint32, _ string) error {
			if pid == 2 {
				return errors.New("test: the donor's copy is held back")
			}
			return nil
		}
	})
	c.Restart(t, victim)
	return c, p, victim
}

// writeDonor writes n vertices into partition 2, the donor, numbered
// from its range's start on past from.
func writeDonor(t *testing.T, c *Cluster, from, n int) {
	t.Helper()
	lo := ShardBounds(1, 2).Lo
	for i := from; i < from+n; i++ {
		vid := lo + uint64(i) + 1
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := retryOnLeader(ctx, c, 2, func(x *kv.Txn) error {
			return x.CreateVertex(2, vid, []uint16{7})
		})
		cancel()
		if err != nil {
			t.Fatalf("write vertex %d into the donor: %v", vid, err)
		}
	}
}

// partitionIs reads PD's directory afresh and reports whether partition 1
// has exactly voters, no learner and no stopped replica, with the donor
// gone from it.
func partitionIs(p *PDCluster, voters []uint64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	d, err := p.Client().RefreshDirectory(ctx)
	if err != nil {
		return false
	}
	if _, donor := d.Partitions[2]; donor {
		return false
	}
	m, ok := d.Partitions[1]
	if !ok || len(m.Learners) != 0 || len(m.StoppedReplicas) != 0 {
		return false
	}
	got := slices.Clone(m.Voters)
	slices.Sort(got)
	return slices.Equal(got, voters)
}

// leaderVoters reports whether partition 1's leader has exactly voters.
func leaderVoters(c *Cluster, voters []uint64) bool {
	lead := c.Leader(1)
	if lead == nil {
		return false
	}
	got, err := lead.Voters(1)
	if err != nil {
		return false
	}
	slices.Sort(got)
	return slices.Equal(got, voters)
}

// donorRetired checks that node id holds nothing of the donor but, at
// most, its tombstone.
func donorRetired(t *testing.T, n *cluster.Node) {
	t.Helper()
	if n.Hosts(2) {
		t.Errorf("node %d still runs the donor's group", n.ID())
	}
	st, ok, err := n.ReplicaStateForTest(2)
	if err != nil {
		t.Fatal(err)
	}
	if ok && st != cluster.ReplicaTombstone {
		t.Errorf("node %d's record of the donor is %v, want a tombstone or none", n.ID(), st)
	}
	_, rows, err := digest(n, 2)
	if err == nil && rows > 0 {
		t.Errorf("node %d still holds %d rows of the donor", n.ID(), rows)
	}
}

// equalRows waits until every listed node holds the same rows of
// partition 1 as its leader.
func equalRows(t *testing.T, c *Cluster, ids []uint64) {
	t.Helper()
	testkit.Converge(t, time.Minute, ids, func(id uint64) (string, error) {
		d, _, err := digest(c.Node(id), 1)
		return d, err
	}, "partition 1's rows to be equal on %v", ids)
}

// A stuck acceptor, with a free store: PD adds the replacement there
// first, then removes the stopped replica, whose node drops it and the
// donor it was stuck on.
func TestAStuckAcceptorIsReplacedOnAFreeStore(t *testing.T) {
	c, p, victim := stuckAcceptor(t, true)
	var want []uint64
	for id := uint64(1); id <= 4; id++ {
		if id != victim {
			want = append(want, id)
		}
	}
	testkit.WaitFor(t, 2*time.Minute, func() bool {
		return partitionIs(p, want) && leaderVoters(c, want) &&
			!c.Node(4).IsPlaceholder(1) && !c.Node(victim).Hosts(1) && !c.Node(victim).Hosts(2)
	}, "partition 1 to be on %v with node %d's stopped replica gone", want, victim)
	equalRows(t, c, want)

	n := c.Node(victim)
	if st, ok, err := n.ReplicaStateForTest(1); err != nil || !ok || st != cluster.ReplicaTombstone {
		t.Errorf("node %d's record of the acceptor is %v (held %v, %v), want a tombstone", victim, st, ok, err)
	}
	donorRetired(t, n)
}

// A stuck acceptor, with no free store: PD removes the stopped replica
// first, and adds it back on its own store from a copy of the acceptor.
// The node retires the donor it was stuck on as the acceptor is dropped,
// so the re-add's range is not refused as overlapping it.
func TestAStuckAcceptorIsRebuiltInPlace(t *testing.T) {
	c, p, victim := stuckAcceptor(t, false)
	want := []uint64{1, 2, 3}
	n := c.Node(victim)
	testkit.WaitFor(t, 2*time.Minute, func() bool {
		if !partitionIs(p, want) || !leaderVoters(c, want) || n.IsPlaceholder(1) || !n.Hosts(1) {
			return false
		}
		r, err := n.Range(1)
		return err == nil && r == kv.FullRange()
	}, "node %d's replica of partition 1 to be rebuilt as a voter of %v", victim, want)
	equalRows(t, c, want)

	if st, ok, err := n.ReplicaStateForTest(1); err != nil || !ok || st != cluster.ReplicaNormal {
		t.Errorf("node %d's record of the acceptor is %v (held %v, %v), want normal", victim, st, ok, err)
	}
	var rebuilt bool
	for _, in := range n.InstalledCopiesForTest() {
		rebuilt = rebuilt || in.Partition == 1
	}
	if !rebuilt {
		t.Errorf("node %d's acceptor was not rebuilt from a copy: it was never stuck", victim)
	}
	donorRetired(t, n)
}

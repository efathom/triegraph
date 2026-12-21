package clustertest

import (
	"context"
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftdb"
	"triegraph/internal/testkit"
)

// rebalanceStore is every node's data store in the rebalance tests:
// 2 MiB memtables, so that a partition of a few MiB is mostly in flushed
// tables, which is all kv.PartitionSize -- and so PD's score -- counts.
// It counts only tables wholly inside the partition's prefix, which is why
// the partitions are 8 MiB, several tables each: at 2 MiB, PD saw almost
// none of them. The size measured also depends on which store leads, since
// each store's tables fall differently and PD reads the leader's. The
// caches are small, so four nodes in one process stay small. The raft
// log's memtables are larger: its 1 MiB value threshold needs a batch,
// 15% of one, at least that big.
var (
	rebalanceStore     = kv.Options{BlockCacheSize: 8 << 20, MemTableSize: 2 << 20, NumMemtables: 2, NumCompactors: 2}
	rebalanceRaftStore = raftdb.Sizes{BlockCacheSize: 8 << 20, MemTableSize: 16 << 20, NumMemtables: 2}
)

const (
	rebalanceParts     = 8
	rebalancePartBytes = 8 << 20
	rebalanceJoiner    = uint64(4)
)

// A node added empty to a loaded cluster, with nothing in any node's
// configuration naming it, is given replicas by PD's rebalancing until it
// holds its share of the data; and every replica moved holds the rows its
// partition's other replicas do.
func TestAnEmptyNodeFillsUp(t *testing.T) {
	p, c := loadedForRebalance(t, 1)
	openUnconfigured(t, c, rebalanceJoiner)
	waitRebalanced(t, p, c)
}

// A rebalance move under way when PD's leader dies is carried on by the
// next one from its replicated record: the target votes, the source is
// gone, and no learner is left behind.
func TestAMoveSurvivesAPDLeaderChange(t *testing.T) {
	p, c := loadedForRebalance(t, 3)
	openUnconfigured(t, c, rebalanceJoiner)

	var moving pd.Move
	testkit.WaitFor(t, time.Minute, func() bool {
		lead := p.LeaderID()
		if lead == 0 {
			return false
		}
		for _, m := range p.Node(lead).State().Directory().Moves {
			moving = m
			return true
		}
		return false
	}, "PD to record a move")
	dead := p.LeaderID()
	t.Logf("killing PD leader %d while partition %d moves from store %d to store %d",
		dead, moving.Partition, moving.Source, moving.Target)
	p.Kill(dead)
	testkit.WaitFor(t, time.Minute, func() bool {
		lead := p.LeaderID()
		return lead != 0 && lead != dead
	}, "PD to elect a new leader")

	d := waitRebalanced(t, p, c)
	part := d.Partitions[moving.Partition]
	if !part.HasVoter(moving.Target) || part.HasVoter(moving.Source) {
		t.Errorf("partition %d ended with voters %v; the move from %d to %d did not finish",
			moving.Partition, part.Voters, moving.Source, moving.Target)
	}
}

// loadedForRebalance starts a PD of pdNodes nodes and three stores holding
// rebalanceParts partitions of about rebalancePartBytes each, and waits
// until PD sees most of that data.
func loadedForRebalance(t *testing.T, pdNodes int) (*PDCluster, *Cluster) {
	t.Helper()
	// Sizing is off, or PD would merge the small partitions. Rebalancing is
	// left as PD has it by default.
	p := StartPD(t, pdNodes, func(cfg *pd.Config) {
		cfg.Sizing.NoSplit, cfg.Sizing.NoMerge = true, true
	})
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := p.Client().Bootstrap(ctx, bootstrapFor(rebalanceParts)); err != nil {
			t.Fatal(err)
		}
	}
	c := Start(t, 3, rebalanceParts, WithPD(p), WithHeartbeat(200*time.Millisecond),
		WithDataStore(rebalanceStore, rebalanceRaftStore))
	for i, pid := range c.Partitions() {
		fillShard(t, c, pid, ShardBounds(i, rebalanceParts), rebalancePartBytes)
	}
	// Most of the data is flushed and reported before the new node comes:
	// the loaded stores' scores are what it is balanced against.
	testkit.WaitFor(t, time.Minute, func() bool {
		d := pdDirectory(p)
		return d != nil && storeScores(d)[1] >= rebalanceParts*rebalancePartBytes/2
	}, "PD to see store 1 hold at least half of the %d MiB written", rebalanceParts*rebalancePartBytes>>20)
	return p, c
}

// pdDirectory is PD's directory as its leader has it now, not the
// client's copy, which may be up to its TTL old; nil if PD cannot answer.
func pdDirectory(p *PDCluster) *pd.Directory {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	d, err := p.Client().RefreshDirectory(ctx)
	if err != nil {
		return nil
	}
	return d
}

// storeScores is each store's score as PD computes it: the leader-reported
// bytes of the partitions it votes in.
func storeScores(d *pd.Directory) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, part := range d.Partitions {
		var b uint64
		if st, ok := d.Stores[part.Leader]; ok {
			b = st.PartitionBytes[part.ID]
		}
		for _, v := range part.Voters {
			out[v] += b
		}
	}
	return out
}

// waitRebalanced waits until the joiner's score is within
// ReplicaImbalance of the mean with every partition at three voters and
// no learner, then checks every partition's voters hold the same rows. It
// returns the directory it settled on.
func waitRebalanced(t *testing.T, p *PDCluster, c *Cluster) *pd.Directory {
	t.Helper()
	var (
		last    map[uint64]uint64
		settled *pd.Directory
	)
	ok := testkit.Within(3*time.Minute, func() bool {
		d := pdDirectory(p)
		if d == nil {
			return false
		}
		last = storeScores(d)
		var sum uint64
		for id := uint64(1); id <= rebalanceJoiner; id++ {
			sum += last[id]
		}
		mean := float64(sum) / float64(rebalanceJoiner)
		if f := float64(last[rebalanceJoiner]); f < mean*(1-pd.DefaultReplicaImbalance) || f > mean*(1+pd.DefaultReplicaImbalance) {
			return false
		}
		for _, part := range d.Partitions {
			if len(part.Voters) != 3 || len(part.Learners) != 0 {
				return false
			}
		}
		// Settled means no move under way either, as PD's leader records
		// them; the client's directory does not carry the records.
		lead := p.LeaderID()
		if lead == 0 || len(p.Node(lead).State().Directory().Moves) != 0 {
			return false
		}
		settled = d
		return true
	})
	if !ok {
		t.Fatalf("store %d's score did not come within %.0f%% of the mean, settled; last scores %v",
			rebalanceJoiner, pd.DefaultReplicaImbalance*100, last)
	}
	t.Logf("scores: %v", last)

	for _, pid := range c.Partitions() {
		lead := c.Leader(pid)
		if lead == nil {
			c.WaitForLeader(t, pid)
			lead = c.Leader(pid)
		}
		vs, err := lead.Voters(pid)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(vs)
		testkit.Converge(t, time.Minute, vs, func(id uint64) (string, error) {
			d, _, err := digest(c.Node(id), pid)
			return d, err
		}, "partition %d's rows on voters %v", pid, vs)
	}
	return settled
}

// fillShard writes about size bytes of incompressible vertex properties
// into partition pid, at vertex ids in its range r, through its leader.
// Each value is under the store's 1 KiB value-log threshold, so the rows
// live in the LSM tables, where kv.PartitionSize counts them.
func fillShard(t *testing.T, c *Cluster, pid uint32, r kv.VIDRange, size int) {
	t.Helper()
	const (
		valueBytes = 900
		perTxn     = 32
	)
	rows := (size + valueBytes - 1) / valueBytes
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(2*time.Minute))
	defer cancel()
	for i := 0; i < rows; i += perTxn {
		vals := make([][]byte, 0, perTxn)
		for range min(perTxn, rows-i) {
			v := make([]byte, valueBytes)
			_, _ = rand.Read(v)
			vals = append(vals, v)
		}
		err := retryOnLeader(ctx, c, pid, func(x *kv.Txn) error {
			for k, v := range vals {
				vid := r.Lo + uint64(i+k) + 1
				if err := x.CreateVertex(pid, vid, []uint16{7}); err != nil {
					return err
				}
				if err := x.Set(kv.VertexPropKey(pid, vid, 1), v); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("fill partition %d, rows %d..: %v", pid, i, err)
		}
	}
}

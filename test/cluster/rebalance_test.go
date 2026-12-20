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

// rebalanceStore is every node's data store in TestAnEmptyNodeFillsUp:
// 2 MiB memtables, so that a partition of a few MiB is mostly in flushed
// tables, which is all kv.PartitionSize -- and so PD's score -- counts;
// and small caches, so four nodes in one process stay small. The raft
// log's memtables are larger: its 1 MiB value threshold needs a batch,
// 15% of one, at least that big.
var (
	rebalanceStore     = kv.Options{BlockCacheSize: 8 << 20, MemTableSize: 2 << 20, NumMemtables: 2, NumCompactors: 2}
	rebalanceRaftStore = raftdb.Sizes{BlockCacheSize: 8 << 20, MemTableSize: 16 << 20, NumMemtables: 2}
)

// A node added empty to a loaded cluster, with nothing in any node's
// configuration naming it, is given replicas by PD's rebalancing until it
// holds its share of the data; and every replica moved holds the rows its
// partition's other replicas do.
func TestAnEmptyNodeFillsUp(t *testing.T) {
	const (
		parts     = 8
		partBytes = 8 << 20
		joiner    = uint64(4)
		heartbeat = 200 * time.Millisecond
	)
	// Sizing is off, or PD would merge the small partitions. Rebalancing is
	// left as PD has it by default.
	p := StartPD(t, 1, func(cfg *pd.Config) {
		cfg.Sizing.NoSplit, cfg.Sizing.NoMerge = true, true
	})
	{
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
			t.Fatal(err)
		}
	}
	c := Start(t, 3, parts, WithPD(p), WithHeartbeat(heartbeat),
		WithDataStore(rebalanceStore, rebalanceRaftStore))
	for i, pid := range c.Partitions() {
		fillShard(t, c, pid, ShardBounds(i, parts), partBytes)
	}

	// What PD sees: each store's score, from the leaders' reports.
	directory := func() *pd.Directory {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		d, err := p.Client().RefreshDirectory(ctx)
		if err != nil {
			return nil
		}
		return d
	}
	scoresOf := func(d *pd.Directory) map[uint64]uint64 {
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
	// Most of the data is flushed and reported before the new node comes:
	// the loaded stores' scores are what it is balanced against.
	testkit.WaitFor(t, time.Minute, func() bool {
		d := directory()
		if d == nil {
			return false
		}
		return scoresOf(d)[1] >= parts*partBytes/2
	}, "PD to see store 1 hold at least half of the %d MiB written", parts*partBytes>>20)

	openUnconfigured(t, c, joiner)

	var last map[uint64]uint64
	settled := testkit.Within(3*time.Minute, func() bool {
		d := directory()
		if d == nil {
			return false
		}
		last = scoresOf(d)
		var sum uint64
		for id := uint64(1); id <= joiner; id++ {
			sum += last[id]
		}
		mean := float64(sum) / float64(joiner)
		if f := float64(last[joiner]); f < mean*(1-pd.DefaultReplicaImbalance) || f > mean*(1+pd.DefaultReplicaImbalance) {
			return false
		}
		// Settled: every partition at three voters and nothing being added.
		for _, part := range d.Partitions {
			if len(part.Voters) != 3 || len(part.Learners) != 0 {
				return false
			}
		}
		return true
	})
	if !settled {
		t.Fatalf("store %d's score did not come within %.0f%% of the mean, settled; last scores %v",
			joiner, pd.DefaultReplicaImbalance*100, last)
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

// Package clustertest starts an in-process cluster over real loopback gRPC:
// real Badger in temp dirs, real raft, real streams between nodes. Only the
// process boundary is missing.
package clustertest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/raftdb"
	"triegraph/internal/rpc"
	"triegraph/internal/server"
	"triegraph/internal/snapfile"
	"triegraph/internal/testkit"
	"triegraph/internal/txn"
)

// Cluster is N nodes sharing one topology.
type Cluster struct {
	cfgs  map[uint64]cluster.Config
	nodes map[uint64]*cluster.Node
	parts []uint32
	// pd, when set, is linked to every node as it opens -- voters,
	// learners, coordinator-only nodes and restarts alike. A cluster
	// member takes its catalog ids from PD and refuses new names until it
	// links, so a node opened without the link cannot register a schema.
	pd *PDCluster
	// heartbeat is how often a linked node heartbeats PD; 0 is an hour.
	// See WithHeartbeat.
	heartbeat time.Duration
	// copiesBefore holds each node's copy counts from its earlier runs:
	// a node counts in memory, from zero at each start, so the harness
	// keeps what a node had counted when it closes. See CopyStats.
	copiesBefore map[uint64]cluster.CopyStats
}

// Option customises a cluster before its nodes open.
type Option func(*startOptions)

type startOptions struct {
	services func(nodeID uint64) []func(*grpc.Server, *cluster.Node)
	learners int
	managed  bool
	// closeInterval overrides how often an idle partition's time is
	// closed; 0 keeps the node's default.
	closeInterval time.Duration
	// sealTimeout overrides cluster.Config.SealTimeout; 0 keeps the
	// node's default.
	sealTimeout time.Duration
	// donorRetention overrides cluster.Config.DonorRetention; 0 keeps the
	// node's default.
	donorRetention time.Duration
	pd             *PDCluster
	heartbeat      time.Duration
	// nonHosting is how many extra stores to bring up that host NO
	// partition, for tests that need a coordinator which must forward every
	// step to a holder.
	nonHosting int
	// placement overrides which voters hold each partition. See
	// WithPlacement.
	placement map[uint32][]uint64
	// ranges overrides ShardBounds, one per partition. See WithRanges.
	ranges []kv.VIDRange
	// snapshotEntries and gcInterval: see WithProductionSnapshots and
	// WithGCInterval.
	snapshotEntries uint64
	gcInterval      time.Duration
	// ringBytes overrides a node's delta ring size. See WithDeltaRingBytes.
	ringBytes map[uint64]int
	// chunkBytes and batchBytes override snapfile's copy sizes, and
	// snapshotBytesPerSec caps every node's copy bandwidth. See
	// WithSnapshotSizes and WithSnapshotBytesPerSec.
	chunkBytes, batchBytes int
	snapshotBytesPerSec    int64
	// spare is how many extra stores to bring up holding an empty replica
	// of every partition that no configuration names. See WithSpareNode.
	spare int
	// dataStore and raftStore size every node's stores. See
	// WithDataStore.
	dataStore *kv.Options
	raftStore *raftdb.Sizes
}

// WithSnapshotSizes makes partition copies small-grained: chunk is the size
// of one piece on the wire (snapfile.ChunkBytes) and batch the size a copy's
// batches aim at (snapfile.BatchBytes). A partition of a few tens of MiB then
// spans hundreds of chunks and batches, so a test can stop a transfer or an
// install part way. The sizes are package variables, so they hold for every
// node in the process, and are restored when the test ends.
func WithSnapshotSizes(chunk, batch int) Option {
	return func(o *startOptions) { o.chunkBytes, o.batchBytes = chunk, batch }
}

// WithSnapshotBytesPerSec caps each node's copy bandwidth
// (cluster.Config.SnapshotBytesPerSec), so a transfer lasts long enough for
// a test to act on it part way.
func WithSnapshotBytesPerSec(n int64) Option {
	return func(o *startOptions) { o.snapshotBytesPerSec = n }
}

// WithSpareNode adds one store that hosts an empty replica of every
// partition and is in no partition's configuration: the shape a store
// takes when an operator moves a replica onto it. A node starts a group
// only for a partition its configuration lists, so a store hosting nothing
// (WithNonHostingNode) cannot take a replica; this one is listed as a
// learner in its own configuration, which starts the group with no peers,
// and the harness never adds it, so raft knows nothing of it until a
// configuration change names it.
func WithSpareNode() Option {
	return func(o *startOptions) { o.spare = 1 }
}

// WithDataStore sizes every node's stores' memory -- block caches,
// memtables, compactors -- instead of the production defaults: the data
// store by data (cluster.Config.DataStore) and the raft log's by raft
// (cluster.Config.RaftStore). Every node of the harness shares one process,
// so a test that measures memory shrinks the caches that would otherwise
// fill to gigabytes and hide what it measures.
func WithDataStore(data kv.Options, raft raftdb.Sizes) Option {
	return func(so *startOptions) { so.dataStore, so.raftStore = &data, &raft }
}

// WithRanges gives the partitions explicit vid ranges instead of
// ShardBounds' even tiling. The Ring keys vertices in 47 bits, so a test
// that samples a multi-partition graph needs every partition's range to
// start below 2^47 -- which the even tiling of a 64-bit space does not.
// The ranges must tile the keyspace, as ShardBounds does.
func WithRanges(ranges []kv.VIDRange) Option {
	return func(o *startOptions) { o.ranges = ranges }
}

// WithPlacement puts each partition on only the listed voters instead of
// on every node, so a node can hold some partitions and not others -- what
// a request that mixes local and remote partitions needs. A node listed
// nowhere hosts nothing. Not combined with learners: they join every
// partition.
func WithPlacement(placement map[uint32][]uint64) Option {
	return func(o *startOptions) { o.placement = placement }
}

// WithDeltaRingBytes sizes each listed node's delta rings (one per hosted
// partition; server.ServingOptions.DeltaRingBytes) instead of the 256 MiB
// default, so a test can make a stalled subscriber lap one. Only the
// sampling harness binds a Serving, so only it reads this.
func WithDeltaRingBytes(perNode map[uint64]int) Option {
	return func(o *startOptions) { o.ringBytes = perNode }
}

// WithServices registers extra gRPC services on every node, before it starts
// serving. The callback is given the node id so a test can hold a handle to
// whatever it registers, per node.
func WithServices(f func(nodeID uint64) []func(*grpc.Server, *cluster.Node)) Option {
	return func(o *startOptions) { o.services = f }
}

// WithPD attaches a PD client to every node as it comes up, BEFORE the
// harness sets partition ranges.
//
// The ordering is the point. Setting a range is a write, and on a managed
// multi-partition cluster a write needs a timestamp that orders across
// partitions — so a cluster that attached PD afterwards could not finish
// starting.
func WithPD(p *PDCluster) Option {
	return func(o *startOptions) { o.pd = p }
}

// WithHeartbeat has every node linked to PD heartbeat every d instead of
// hourly. Hourly is the default because most tests want PD's timestamps,
// not its scheduler: a heartbeat is when PD plans and hands out operators,
// so with this the scheduler acts on the cluster.
func WithHeartbeat(d time.Duration) Option {
	return func(o *startOptions) { o.heartbeat = d }
}

// WithManagedStore opens every node's data store in Badger's managed
// mode, where a write carries an explicit commit timestamp and a read can
// name one.
func WithManagedStore() Option {
	return func(o *startOptions) { o.managed = true }
}

// WithCloseInterval sets how often a partition leader closes an idle
// partition's time (cluster.Config.CloseInterval).
func WithCloseInterval(d time.Duration) Option {
	return func(o *startOptions) { o.closeInterval = d }
}

// WithSealTimeout sets how long a donor stays sealed for a merge that has
// not applied before its leader's sweeper aborts it
// (cluster.Config.SealTimeout).
func WithSealTimeout(d time.Duration) Option {
	return func(o *startOptions) { o.sealTimeout = d }
}

// WithDonorRetention sets how long a merged-away donor is kept before it
// retires (cluster.Config.DonorRetention).
func WithDonorRetention(d time.Duration) Option {
	return func(o *startOptions) { o.donorRetention = d }
}

// WithProductionSnapshots keeps and truncates the raft log as production
// does -- 1024 entries kept, a lagging follower held for 5 minutes --
// instead of keeping 8 entries and holding for none, which sends a
// follower a copy as soon as it falls a little behind: a test of what the
// log keeps must not have a copy covering it at every turn.
func WithProductionSnapshots() Option {
	return func(o *startOptions) { o.snapshotEntries = 0 }
}

// WithGCInterval sets how often the Raft log is truncated
// (cluster.Config.GCInterval).
func WithGCInterval(d time.Duration) Option {
	return func(o *startOptions) { o.gcInterval = d }
}

// WithLearners adds `n` extra nodes that are NON-VOTING replicas of every
// partition.
//
// They are added the way production adds one -- the voters bootstrap
// first, then the leader proposes ConfChangeAddLearnerNode -- because
// etcd/raft has no learner form of raft.Peer: a node that bootstraps with
// a peer list is a voter no matter what the directory says.
func WithLearners(n int) Option {
	return func(o *startOptions) { o.learners = n }
}

// WithNonHostingNode adds one store that hosts NO partition. It is a
// coordinator-only node: every transactional step and read it issues has
// to be forwarded to a holder, which is the txn-forwarding path under test.
func WithNonHostingNode() Option {
	return func(o *startOptions) { o.nonHosting = 1 }
}

// Start brings up `nodes` nodes hosting `parts` partitions, every node a
// voter in every partition, and waits for each partition to elect.
func Start(t *testing.T, nodes, parts int, opts ...Option) *Cluster {
	t.Helper()
	o := startOptions{snapshotEntries: 64}
	for _, opt := range opts {
		opt(&o)
	}
	if nodes < 1 || parts < 1 {
		t.Fatalf("Start(%d, %d): both must be positive", nodes, parts)
	}
	if o.ranges != nil && len(o.ranges) != parts {
		t.Fatalf("Start(%d, %d): %d ranges given", nodes, parts, len(o.ranges))
	}
	if o.chunkBytes != 0 || o.batchBytes != 0 {
		chunk, batch := snapfile.ChunkBytes, snapfile.BatchBytes
		t.Cleanup(func() { snapfile.ChunkBytes, snapfile.BatchBytes = chunk, batch })
		if o.chunkBytes != 0 {
			snapfile.ChunkBytes = o.chunkBytes
		}
		if o.batchBytes != 0 {
			snapfile.BatchBytes = o.batchBytes
		}
	}

	// Every node's Peers map must be complete before ANY node starts, so
	// the addresses are reserved up front — and the sockets are held open
	// until each node takes its own, which is what keeps the reservation
	// from being a race.
	ids := make([]uint64, 0, nodes)
	peers := map[uint64]string{}
	lis := map[uint64]net.Listener{}
	for i := 1; i <= nodes; i++ {
		id := uint64(i)
		ids = append(ids, id)
		peers[id], lis[id] = reservePort(t)
	}
	learnerIDs := make([]uint64, 0, o.learners)
	for i := nodes + 1; i <= nodes+o.learners; i++ {
		id := uint64(i)
		learnerIDs = append(learnerIDs, id)
		peers[id], lis[id] = reservePort(t)
	}
	observerIDs := make([]uint64, 0, o.nonHosting)
	for i := nodes + o.learners + 1; i <= nodes+o.learners+o.nonHosting; i++ {
		id := uint64(i)
		observerIDs = append(observerIDs, id)
		peers[id], lis[id] = reservePort(t)
	}
	spareIDs := make([]uint64, 0, o.spare)
	for i := nodes + o.learners + o.nonHosting + 1; i <= nodes+o.learners+o.nonHosting+o.spare; i++ {
		id := uint64(i)
		spareIDs = append(spareIDs, id)
		peers[id], lis[id] = reservePort(t)
	}
	pmap := map[uint32]cluster.Partition{}
	pids := make([]uint32, 0, parts)
	for p := 1; p <= parts; p++ {
		voters := ids
		if v, ok := o.placement[uint32(p)]; ok {
			voters = v
		}
		pmap[uint32(p)] = cluster.Partition{Voters: voters, Learners: learnerIDs}
		pids = append(pids, uint32(p))
	}

	c := &Cluster{
		cfgs:  map[uint64]cluster.Config{},
		nodes: map[uint64]*cluster.Node{},
		parts: pids,
	}
	all := append(append(append([]uint64(nil), ids...), learnerIDs...), observerIDs...)
	for _, id := range append(all, spareIDs...) {
		partitions := pmap
		if o.placement != nil {
			partitions = map[uint32]cluster.Partition{}
			for pid, part := range pmap {
				if slices.Contains(part.Voters, id) {
					partitions[pid] = part
				}
			}
		}
		for _, obs := range observerIDs {
			if id == obs {
				partitions = map[uint32]cluster.Partition{}
			}
		}
		if slices.Contains(spareIDs, id) {
			partitions = map[uint32]cluster.Partition{}
			for pid, part := range pmap {
				partitions[pid] = cluster.Partition{Voters: part.Voters, Learners: []uint64{id}}
			}
		}
		c.cfgs[id] = cluster.Config{
			NodeID:         id,
			Addr:           peers[id],
			Listener:       lis[id],
			Peers:          peers,
			Partitions:     partitions,
			RaftDir:        t.TempDir(),
			DataDir:        t.TempDir(),
			CloseInterval:  o.closeInterval,
			SealTimeout:    o.sealTimeout,
			DonorRetention: o.donorRetention,
			// 100ms ticks give a 1s election timeout (ElectionTick is 10).
			//
			// NOT lower. At 20ms the timeout is 200ms, and a cluster running
			// at bare quorum under -race on a loaded CI runner exceeds that
			// on an ordinary scheduling hiccup: CheckQuorum then makes the
			// leader resign, and the resulting election churn can stop
			// progress entirely. That is what failed PR #5's CI — a test
			// that kills a FOLLOWER saw the leader step down anyway.
			TickMS:              100,
			GCInterval:          o.gcInterval,
			ManagedStore:        cluster.StoreMode(o.managed),
			SnapshotBytesPerSec: o.snapshotBytesPerSec,
			DataStore:           o.dataStore,
			RaftStore:           o.raftStore,
			// A node that links to PD keeps replica records, as
			// triegraphd's does: they, not the config, say what it hosts.
			LinksPD: o.pd != nil,
		}
		if o.snapshotEntries != 0 {
			// Copies as often as the old periodic snapshots: a log kept
			// to an eighth of snapshotEntries, truncated every 50 ms, and
			// a follower that stops answering held for one second, not
			// five minutes, so a test sees it caught up by a copy in
			// seconds.
			cfg := c.cfgs[id]
			cfg.LogKeepEntries = o.snapshotEntries / 8
			if o.gcInterval == 0 {
				cfg.LogGCInterval = 50 * time.Millisecond
			}
			cfg.HoldLaggingFor = time.Second
			c.cfgs[id] = cfg
		}
		if o.services != nil {
			cfg := c.cfgs[id]
			cfg.RegisterServices = o.services(id)
			c.cfgs[id] = cfg
		}
	}
	// Linked as each node opens (see open), before any range is set: see
	// WithPD.
	c.pd, c.heartbeat = o.pd, o.heartbeat
	for _, id := range ids {
		c.open(t, id)
	}
	t.Cleanup(c.Stop)

	for _, pid := range pids {
		c.WaitForLeader(t, pid)
	}

	// Learners come up only once the voters have a leader to add them:
	// a learner joins an existing configuration, it does not form one.
	for _, id := range learnerIDs {
		c.open(t, id)
	}
	for _, pid := range pids {
		for _, id := range learnerIDs {
			c.AddLearner(t, pid, id)
		}
	}

	// Give each partition the slice of the keyspace it owns. A store whose
	// range record still says "everything" accepts everything, and M2-6's
	// ownership check would never fire. With one partition this is the full
	// range and nothing changes.
	for i, pid := range pids {
		r := ShardBounds(i, parts)
		if o.ranges != nil {
			r = o.ranges[i]
		}
		if err := c.OnLeader(t, pid, func(leader *cluster.Node) error {
			sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			return leader.SetRange(sctx, pid, r)
		}); err != nil {
			t.Fatalf("set range for partition %d: %v", pid, err)
		}
		Eventually(t, fmt.Sprintf("partition %d's range to replicate", pid), func() bool {
			for _, n := range c.Nodes() {
				if !slices.Contains(n.Partitions(), pid) {
					continue // placed elsewhere (WithPlacement)
				}
				got, err := n.Range(pid)
				if err != nil || got != r {
					return false
				}
			}
			return true
		})
	}

	// Coordinator-only nodes last: they host nothing, so the range
	// replication above must not wait on them. Spare nodes too: their
	// replicas are in no configuration until a test moves one there.
	for _, id := range append(observerIDs, spareIDs...) {
		c.open(t, id)
	}
	return c
}

// Configure changes a node's configuration from its next start on: a test
// kills the node, configures it and restarts it.
func (c *Cluster) Configure(id uint64, fn func(*cluster.Config)) {
	cfg := c.cfgs[id]
	fn(&cfg)
	c.cfgs[id] = cfg
}

// CopyBytesHeld is how many bytes of partition copies node id holds in its
// copy directory as a receiver: partly received copies and staged ones. A
// test reads it to act when a transfer is part way.
func (c *Cluster) CopyBytesHeld(t *testing.T, id uint64) int64 {
	t.Helper()
	dir := c.cfgs[id].SnapshotDir
	if dir == "" {
		dir = filepath.Join(c.cfgs[id].DataDir, "snapshots")
	}
	var held int64
	for _, ext := range []string{".part", ".staged"} {
		m, err := filepath.Glob(filepath.Join(dir, "*"+ext))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range m {
			if st, err := os.Stat(p); err == nil {
				held += st.Size()
			}
		}
	}
	return held
}

// ShardBounds splits the keyspace into `parts` contiguous slices.
//
// The last one runs to the top, so the slices tile exactly however the
// division rounds. Both the stores' range records and PD's directory derive
// from this — two sources of truth for one boundary is precisely the
// mismatch the epoch check exists to catch.
func ShardBounds(i, parts int) kv.VIDRange {
	step := (^uint64(0)) / uint64(parts)
	lo := step * uint64(i)
	hi := lo + step
	if i == parts-1 {
		hi = ^uint64(0)
	}
	return kv.VIDRange{Lo: lo, Hi: hi}
}

// Coordinator builds a transaction coordinator over this cluster, taking
// timestamps from a real PD.
func (c *Cluster) Coordinator(t *testing.T, p *PDCluster) *txn.Coordinator {
	t.Helper()
	leader := c.Leader(1)
	if leader == nil {
		c.WaitForLeader(t, 1)
		leader = c.Leader(1)
	}
	return txn.NewCoordinator(
		p.Client(),
		&cluster.TxnRouter{Node: leader, PD: p.Client()},
		10_000,
	)
}

func (c *Cluster) open(t *testing.T, id uint64) {
	t.Helper()
	n, err := cluster.Open(c.cfgs[id])
	if err != nil {
		t.Fatalf("open node %d: %v", id, err)
	}
	// The node owns the reserved listener now and will close it. Clear it
	// so a Restart binds Addr afresh rather than handing over a socket that
	// has already been closed.
	cfg := c.cfgs[id]
	cfg.Listener = nil
	c.cfgs[id] = cfg
	c.nodes[id] = n
	if c.pd != nil {
		if err := linkPD(n, c.pd, c.heartbeat); err != nil {
			t.Fatalf("link node %d to PD: %v", id, err)
		}
	}
}

// linkPD links n to p, heartbeating every every (0: hourly), bounded: a
// link waits for PD indefinitely, and a test whose PD never answers
// should fail, not hang.
func linkPD(n *cluster.Node, p *PDCluster, every time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if every == 0 {
		every = time.Hour
	}
	return n.StartPDLink(ctx, p.Client(), every)
}

// reservePort binds a loopback port and KEEPS the socket, returning both
// the address and the listener for the server to take over.
//
// Not "pick a port, close it, bind it again later": between the close and
// the rebind anything on the host can take that port, this process's own
// outbound loopback dials included — every node in these tests opens gRPC
// connections drawn from the same ephemeral range. That race turned up as a
// CI failure ("bind: address already in use") once M2-4 added two more
// clusters to the package and pushed the number of reservations up.
//
// The caller must hand the listener to cluster.Config.Listener or
// pd.Config.Listener, which take ownership and close it.
func reservePort(t *testing.T) (string, net.Listener) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l.Addr().String(), l
}

func (c *Cluster) Node(id uint64) *cluster.Node { return c.nodes[id] }

// AttachPD gives every node a PD client.
//
// A managed multi-partition cluster needs one: commit and read timestamps
// have to order ACROSS partitions and only PD can say so, which
// cluster.Node.commitTS refuses to fake. The heartbeat interval is long
// because these tests want the timestamp source, not the scheduler.
func (c *Cluster) AttachPD(t *testing.T, p *PDCluster) {
	t.Helper()
	c.pd = p // and every node opened from here on
	for id, cfg := range c.cfgs {
		cfg.LinksPD = true // from each node's next start
		c.cfgs[id] = cfg
	}
	for id, n := range c.nodes {
		if err := linkPD(n, p, c.heartbeat); err != nil {
			t.Fatalf("link node %d to PD: %v", id, err)
		}
	}
}

// AddLearner proposes ADD_LEARNER on the partition's leader and waits for
// the membership change to appear in its ConfState.
func (c *Cluster) AddLearner(t *testing.T, pid uint32, id uint64) {
	t.Helper()
	leader := c.Leader(pid)
	if leader == nil {
		t.Fatalf("partition %d has no leader to add a learner through", pid)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	confVer, err := leader.ConfVer(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_ADD_LEARNER, PartitionId: pid, Target: id, ConfVer: confVer,
	}); err != nil {
		t.Fatalf("adding learner %d to partition %d: %v", id, pid, err)
	}
	Eventually(t, fmt.Sprintf("learner %d to join partition %d", id, pid), func() bool {
		return c.Node(id).IsLearner(pid)
	})
}

// Nodes returns every live node, in ascending id order.
func (c *Cluster) Nodes() []*cluster.Node {
	out := make([]*cluster.Node, 0, len(c.nodes))
	for i := uint64(1); i <= uint64(len(c.cfgs)); i++ {
		if n, ok := c.nodes[i]; ok {
			out = append(out, n)
		}
	}
	return out
}

// Leader returns the node currently leading a partition, or nil.
func (c *Cluster) Leader(pid uint32) *cluster.Node {
	for _, n := range c.nodes {
		if id := n.LeaderID(pid); id != 0 {
			if l, ok := c.nodes[id]; ok {
				return l
			}
		}
	}
	return nil
}

// LeaderID is Leader's id, or 0.
func (c *Cluster) LeaderID(pid uint32) uint64 {
	for _, n := range c.nodes {
		if id := n.LeaderID(pid); id != 0 {
			if _, ok := c.nodes[id]; ok {
				return id
			}
		}
	}
	return 0
}

// WaitForLeader blocks until a partition has one.
func (c *Cluster) WaitForLeader(t *testing.T, pid uint32) {
	t.Helper()
	Eventually(t, fmt.Sprintf("partition %d to elect", pid), func() bool {
		return c.Leader(pid) != nil
	})
}

// Kill stops a node abruptly.
//
// NOT a kill -9: the stores are closed, so Badger flushes. What this
// exercises is restart and log replay, not an unflushed page cache. True
// process-level chaos is M2-8, in plan 4.
func (c *Cluster) Kill(id uint64) {
	if n, ok := c.nodes[id]; ok {
		_ = n.Close()
		c.keepCopyStats(id, n)
		delete(c.nodes, id)
	}
}

// keepCopyStats adds a closed node's copy counts to those of its earlier
// runs. Read after the close: a transfer the close cut short is not
// counted, and nothing counts once the node is closed.
func (c *Cluster) keepCopyStats(id uint64, n *cluster.Node) {
	if c.copiesBefore == nil {
		c.copiesBefore = map[uint64]cluster.CopyStats{}
	}
	c.copiesBefore[id] = addCopyStats(c.copiesBefore[id], n.CopyStats())
}

// CopyStats is node id's copy counts over every run of it in this test,
// running or not: what each earlier run had counted when it closed, and
// the running node's own counts. A node's counts are published a moment
// after the event they count -- an install is counted once its rows are
// visible, a send once the receiver has the copy -- so a test that has
// seen a copy's effect waits for its count rather than reading it once.
func (c *Cluster) CopyStats(id uint64) cluster.CopyStats {
	s := c.copiesBefore[id]
	if n, ok := c.nodes[id]; ok {
		s = addCopyStats(s, n.CopyStats())
	}
	return s
}

func addCopyStats(a, b cluster.CopyStats) cluster.CopyStats {
	return cluster.CopyStats{
		Built: a.Built + b.Built, Sent: a.Sent + b.Sent,
		Resumed: a.Resumed + b.Resumed, Installed: a.Installed + b.Installed,
	}
}

// Restart reopens a killed node against the same directories.
func (c *Cluster) Restart(t *testing.T, id uint64) {
	t.Helper()
	if _, live := c.nodes[id]; live {
		c.Kill(id)
	}
	c.open(t, id)
}

func (c *Cluster) Stop() {
	for id, n := range c.nodes {
		_ = n.Close()
		c.keepCopyStats(id, n)
		delete(c.nodes, id)
	}
}

// Partitions lists the partition ids this cluster hosts.
func (c *Cluster) Partitions() []uint32 { return c.parts }

// FirstIndex reports a node's first retained Raft index for a partition. It
// is > 1 only once the log has been compacted, which is what the exit gate
// needs to distinguish a snapshot catch-up from an ordinary one.
func (c *Cluster) FirstIndex(t *testing.T, id uint64, pid uint32) uint64 {
	t.Helper()
	n, ok := c.nodes[id]
	if !ok {
		return 0
	}
	first, err := n.FirstIndex(pid)
	if err != nil {
		t.Fatalf("first index for node %d partition %d: %v", id, pid, err)
	}
	return first
}

// AppliedIndex reports how far a node's data has been applied.
func (c *Cluster) AppliedIndex(t *testing.T, id uint64, pid uint32) uint64 {
	t.Helper()
	n, ok := c.nodes[id]
	if !ok {
		return 0
	}
	idx, err := n.AppliedIndex(pid)
	if err != nil {
		t.Fatalf("applied index for node %d partition %d: %v", id, pid, err)
	}
	return idx
}

// Eventually polls cond until it holds or the deadline passes. Elections and
// replication are asynchronous; a fixed sleep is either flaky or slow.
//
// The deadline is a scaled 20s: with the harness's 8-entry log and 1s hold,
// a follower a loaded runner stalls is caught up by a file copy, not from
// the log, and that is the wait every catch-up here may include.
func Eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	testkit.WaitFor(t, 20*time.Second, cond, "%s", what)
}

// OnLeader runs fn on the node leading pid, again on whichever node then
// leads while no node knows a leader or raft dropped the proposal for want
// of one: a dropped proposal was never in the log, so running fn again
// cannot apply it twice. Any other error is fn's and is returned. It gives
// up after a scaled 30s.
//
// Leader reads one node's belief, which can be stale or empty for an
// election's length; a single write through it then fails or panics.
func (c *Cluster) OnLeader(t *testing.T, pid uint32, fn func(*cluster.Node) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.Scale(30*time.Second))
	defer cancel()
	errNoLeader := errors.New("no node knows a leader")
	return testkit.Retry(ctx, func(err error) bool {
		return errors.Is(err, errNoLeader) || errors.Is(err, raft.ErrProposalDropped)
	}, func() error {
		l := c.Leader(pid)
		if l == nil {
			return fmt.Errorf("partition %d: %w", pid, errNoLeader)
		}
		return fn(l)
	})
}

// SplitPartition cuts a partition on whichever node leads it and waits for
// every node to be hosting the result.
func (c *Cluster) SplitPartition(t *testing.T, pid, newPID uint32, at uint64) {
	t.Helper()
	leader := c.Leader(pid)
	if leader == nil {
		t.Fatalf("partition %d has no leader to split it", pid)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := leader.Split(ctx, pid, newPID, at); err != nil {
		t.Fatalf("split partition %d at %d: %v", pid, at, err)
	}
	// Every replica of the parent ends up hosting the child; a node that
	// hosts nothing (WithNonHostingNode) never does.
	Eventually(t, fmt.Sprintf("every replica to host partition %d", newPID), func() bool {
		for _, n := range c.Nodes() {
			// A placeholder is in no configuration yet: the split is
			// not sent it.
			if !slices.Contains(n.Partitions(), pid) || n.IsPlaceholder(pid) {
				continue
			}
			r, err := n.Range(newPID)
			if err != nil || r.Lo != at {
				return false
			}
		}
		return true
	})
}

// Query runs a Cypher statement on one node's distributed engine and
// materialises the result.
//
// It checks Err after draining, which is the whole reason this is a helper:
// a materialising loop that skips Err reads a failed remote expansion as an
// empty result, and every gate that used one would pass vacuously.
func (c *Cluster) Query(t *testing.T, p *PDCluster, nodeID uint64,
	batched bool, q string) [][]any {
	t.Helper()
	d, err := server.NewDistributed(c.Node(nodeID), p.Client(),
		server.DistributedOptions{Batched: batched})
	if err != nil {
		t.Fatalf("open distributed engine on node %d: %v", nodeID, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := d.Run(ctx, q, nil)
	if err != nil {
		t.Fatalf("run %q: %v", q, err)
	}
	defer res.Close()
	var rows [][]any
	for res.Next() {
		rows = append(rows, append([]any(nil), res.Row()...))
	}
	if err := res.Err(); err != nil {
		t.Fatalf("draining %q: %v", q, err)
	}
	return rows
}

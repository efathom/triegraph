package cluster

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftdb"
	"triegraph/internal/rpc"
	"triegraph/internal/testkit"
)

// recordsConfig is a one-node config in fresh dirs that keeps replica
// records: it says the node will link to PD.
func recordsConfig(t *testing.T, parts map[uint32]Partition) Config {
	t.Helper()
	return Config{
		NodeID:       1,
		Addr:         "127.0.0.1:0",
		Peers:        map[uint64]string{1: "127.0.0.1:0"},
		RaftDir:      t.TempDir(),
		DataDir:      t.TempDir(),
		Partitions:   parts,
		TickMS:       5,
		ManagedStore: StoreMode(false),
		LinksPD:      true,
	}
}

// openFor opens cfg and closes the node when the test ends.
func openFor(t *testing.T, cfg Config) *Node {
	t.Helper()
	cfg.Listener = nil
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// wantRecord fails unless pid's record is in state s.
func wantRecord(t *testing.T, n *Node, pid uint32, s ReplicaState) {
	t.Helper()
	r, ok, err := n.replicaRecord(pid)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || r.State != s {
		t.Errorf("partition %d's record = %+v (present %v), want state %v", pid, r, ok, s)
	}
}

// A store written before replica records existed takes its records from
// what it actually hosts -- configured voters, configured learners, split
// children found by their range records, and retired donors as tombstones
// -- and starts exactly the live ones.
func TestUpgradeSeedsRecordsFromWhatTheNodeHosts(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{
		1: {Voters: []uint64{1}},
		2: {Voters: []uint64{2}, Learners: []uint64{1}},
		4: {Voters: []uint64{1}},
	})
	cfg.Peers[2] = "127.0.0.1:1"
	// The previous release: no records kept.
	old := cfg
	old.LinksPD = false
	n, err := Open(old)
	if err != nil {
		t.Fatal(err)
	}
	// Partition 3, born of a split: its range record is the evidence.
	if err := n.data.ApplyOps([]kv.Op{rangeOp(3, kv.VIDRange{Lo: 100, Hi: 200}, 1)}); err != nil {
		t.Fatal(err)
	}
	// Partition 4, merged away and retired.
	if err := n.retireDonor(4); err != nil {
		t.Fatal(err)
	}
	if recs, err := n.replicaRecords(); err != nil || len(recs) != 0 {
		t.Fatalf("the previous release's path kept records %v (%v)", recs, err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	n = openFor(t, cfg)
	for _, pid := range []uint32{1, 2, 3} {
		wantRecord(t, n, pid, ReplicaNormal)
	}
	wantRecord(t, n, 4, ReplicaTombstone)
	if got := n.Partitions(); !slices.Equal(got, []uint32{1, 2, 3}) {
		t.Errorf("running partitions = %v, want [1 2 3]", got)
	}
}

// After the upgrade the records decide: a partition added to the config
// later is not started, and the log says why.
func TestRecordsWinOverConfigAfterUpgrade(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 1, ReplicaNormal)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	var buf syncBuffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	cfg.Partitions[9] = Partition{Voters: []uint64{1}}
	n = openFor(t, cfg)
	if got := n.Partitions(); !slices.Equal(got, []uint32{1}) {
		t.Errorf("running partitions = %v, want [1]", got)
	}
	if _, ok, err := n.replicaRecord(9); err != nil || ok {
		t.Errorf("partition 9 gained a record from the config (%v)", err)
	}
	const want = "config lists partition 9, which this node's records do not hold"
	if !strings.Contains(buf.String(), want) {
		t.Errorf("the log does not say %q:\n%s", want, buf.String())
	}
}

// A node that hosted nothing on its first start has still been upgraded:
// a partition added to its config later is refused like any other.
func TestANodeWithNoPartitionsIgnoresOneAddedLater(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{})
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	var buf syncBuffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	cfg.Partitions[9] = Partition{Voters: []uint64{1}}
	n = openFor(t, cfg)
	if got := n.Partitions(); len(got) != 0 {
		t.Errorf("running partitions = %v, want none", got)
	}
	const want = "config lists partition 9, which this node's records do not hold"
	if !strings.Contains(buf.String(), want) {
		t.Errorf("the log does not say %q:\n%s", want, buf.String())
	}
}

// A tombstone keeps a partition down, whatever the config says.
func TestATombstonedPartitionIsNotStarted(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{
		1: {Voters: []uint64{1}},
		2: {Voters: []uint64{1}},
	})
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.putReplicaRecord(2, ReplicaRecord{State: ReplicaTombstone, ConfVer: 3}); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openFor(t, cfg)
	if got := n.Partitions(); !slices.Equal(got, []uint32{1}) {
		t.Errorf("running partitions = %v, want [1]", got)
	}
	r, ok, err := n.replicaRecord(2)
	if err != nil || !ok || r != (ReplicaRecord{State: ReplicaTombstone, ConfVer: 3}) {
		t.Errorf("partition 2's record = %+v (present %v, %v), want the tombstone at conf_ver 3", r, ok, err)
	}
}

// No PD, no records: the config is the topology, as it always was.
func TestANodeWithoutPDKeepsNoRecords(t *testing.T) {
	n := singleNode(t)
	if recs, err := n.replicaRecords(); err != nil || len(recs) != 0 {
		t.Errorf("records = %v (%v), want none", recs, err)
	}
}

// A split records its child as it claims the child's range, and retiring
// the merged-away child leaves a tombstone.
func TestASplitAndARetirementKeepTheRecords(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	n := openFor(t, cfg)
	if err := n.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })
	seedVertices(t, n, 1, 10, 60)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 2, ReplicaNormal)
	waitFor(t, "the child to lead", func() bool { return n.LeaderID(2) != 0 })
	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := n.retireDonor(2); err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 2, ReplicaTombstone)
}

// On a managed store a split's record lands at the split's timestamp, far
// above the store's own counter. A later record must still win.
func TestALaterRecordWinsOverASplitsOnAManagedStore(t *testing.T) {
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	cfg.ManagedStore = StoreMode(true)
	n := openFor(t, cfg)
	if err := n.data.ApplyOpsAt(1<<50, []kv.Op{replicaOp(7, ReplicaRecord{State: ReplicaNormal})}); err != nil {
		t.Fatal(err)
	}
	if err := n.putReplicaRecord(7, ReplicaRecord{State: ReplicaTombstone, ConfVer: 4}); err != nil {
		t.Fatal(err)
	}
	wantRecord(t, n, 7, ReplicaTombstone)
}

// startTestPD brings up a one-node PD over loopback and returns a client.
func startTestPD(t *testing.T) *pd.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	p, err := pd.Open(pd.Config{
		NodeID: 1, Addr: addr, Listener: lis, Peers: map[uint64]string{1: addr},
		RaftDir: t.TempDir(), TickMS: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	testkit.WaitFor(t, 10*time.Second, p.IsLeader, "PD to elect")
	c, err := pd.NewClient(map[uint64]string{1: addr}, pd.ClientOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// pdAtConfVer bootstraps PD with partition 1 on node 1 and has node 1
// report it at confVer, as the previous release's leader would have.
func pdAtConfVer(t *testing.T, c *pd.Client, confVer uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "127.0.0.1:1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}, Leader: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Heartbeat(ctx, &rpc.StoreHeartbeatRequest{
		Store:      &rpc.StorePb{Id: 1, Addr: "127.0.0.1:1"},
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1}, Leader: 1, ConfVer: confVer}},
	}); err != nil {
		t.Fatal(err)
	}
	d, err := c.RefreshDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := d.Partitions[1].ConfVer; got != confVer {
		t.Fatalf("PD holds conf_ver %d, want %d", got, confVer)
	}
}

// forgetConfVer removes partition 1's saved ConfVer from a closed node's
// raft store: what a store written before it was kept looks like.
func forgetConfVer(t *testing.T, raftDir string) {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions(raftDir).WithLogger(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(txn *badger.Txn) error {
		return txn.Delete(raftdb.ConfVerKey(1))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// linkedConfVer opens cfg, links it to PD once it leads, and reports
// partition 1's ConfVer once the link has settled -- the count is no longer
// provisional, and the node has heartbeated, so an adoption pass has run on
// it as leader -- then again after a restart.
func linkedConfVer(t *testing.T, cfg Config, c *pd.Client) (linked, restarted uint64) {
	t.Helper()
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.StartPDLink(ctx, c, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the link to settle", func() bool {
		d, err := c.RefreshDirectory(ctx)
		// pdAtConfVer registered the store at another address.
		return err == nil && !g.ConfVerProvisional() && d.Stores[1] != nil && d.Stores[1].Addr == cfg.Addr
	})
	linked = g.ConfVer()
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = openFor(t, cfg)
	if restarted, err = n.ConfVer(1); err != nil {
		t.Fatal(err)
	}
	return linked, restarted
}

// bootedConfig brings up a one-voter partition 1 once, so its raft store
// holds a bootstrapped group, closes it, and returns its config.
func bootedConfig(t *testing.T) Config {
	t.Helper()
	cfg := recordsConfig(t, map[uint32]Partition{1: {Voters: []uint64{1}}})
	cfg.LinksPD = false
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", func() bool { return n.LeaderID(1) == 1 })
	if cv, err := n.ConfVer(1); err != nil || cv != 1 {
		t.Fatalf("a one-voter bootstrap is at conf_ver %d (%v), want 1", cv, err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// A store written before ConfVer was saved counts from 0, below what PD
// knows. On linking it takes PD's, and keeps it across a restart.
func TestUpgradeAdoptsPDsConfVerWhenNoneIsSaved(t *testing.T) {
	c := startTestPD(t)
	pdAtConfVer(t, c, 5)
	cfg := bootedConfig(t)
	forgetConfVer(t, cfg.RaftDir)
	linked, restarted := linkedConfVer(t, cfg, c)
	if linked != 5 || restarted != 5 {
		t.Errorf("conf_ver linked %d, after a restart %d; want PD's 5 both times", linked, restarted)
	}
}

// A saved ConfVer is the group's own count, and PD's is never taken over it.
func TestASavedConfVerIsNotReplacedByPDs(t *testing.T) {
	c := startTestPD(t)
	pdAtConfVer(t, c, 5)
	cfg := bootedConfig(t)
	linked, restarted := linkedConfVer(t, cfg, c)
	if linked != 1 || restarted != 1 {
		t.Errorf("conf_ver linked %d, after a restart %d; want the saved 1 both times", linked, restarted)
	}
}

// A leader whose count is provisional neither reports it nor checks an
// operator against it: PD would take the one, and the other would pass an
// operator computed against a count that may be wrong.
func TestAProvisionalLeaderReportsNoConfVer(t *testing.T) {
	cfg := bootedConfig(t)
	forgetConfVer(t, cfg.RaftDir)
	n := openFor(t, cfg)
	// The bootstrap's conf change replays, counted from 0.
	waitFor(t, "the replay and a leader", func() bool {
		cv, err := n.ConfVer(1)
		return err == nil && cv == 1 && n.LeaderID(1) == 1
	})
	for _, p := range n.heartbeatRequest().GetPartitions() {
		if p.GetId() == 1 && p.GetConfVer() != 0 {
			t.Errorf("a provisional leader reported conf_ver %d, want 0 (no report)", p.GetConfVer())
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := n.ApplyOperator(ctx, &rpc.Operator{
		Kind: rpc.Operator_TRANSFER_LEADER, PartitionId: 1, Target: 1, ConfVer: 1,
	})
	if !errors.Is(err, ErrStaleOperator) {
		t.Errorf("an operator against a provisional count = %v, want ErrStaleOperator", err)
	}
}

// A provisional leader of a partition PD does not know has no count to
// take but its own: it adopts that, rather than asking PD again forever.
func TestAProvisionalLeaderOfAPartitionPDDoesNotKnowAdoptsItsOwn(t *testing.T) {
	c := startTestPD(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores:     []*rpc.StorePb{{Id: 1, Addr: "127.0.0.1:1"}},
		Partitions: []*rpc.PartitionMetaPb{{Id: 2, Voters: []uint64{1}, Leader: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	cfg := bootedConfig(t)
	forgetConfVer(t, cfg.RaftDir)
	n := openFor(t, cfg)
	waitFor(t, "the replay and a leader", func() bool {
		cv, err := n.ConfVer(1)
		return err == nil && cv == 1 && n.LeaderID(1) == 1
	})
	if err := n.StartPDLink(ctx, c, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the count to be adopted", func() bool { return !g.ConfVerProvisional() })
	if got := g.ConfVer(); got != 1 {
		t.Errorf("conf_ver = %d, want its own 1", got)
	}
}

// "PD does not know this partition" is final only when PD said so this
// tick: a cached directory that lacks it may predate PD learning of it.
func TestACachedUnknownIsCheckedWithPDBeforeAdoptingOwn(t *testing.T) {
	c := startTestPD(t)
	pdAtConfVer(t, c, 5)
	cfg := bootedConfig(t)
	forgetConfVer(t, cfg.RaftDir)
	n := openFor(t, cfg)
	waitFor(t, "the replay and a leader", func() bool {
		cv, err := n.ConfVer(1)
		return err == nil && cv == 1 && n.LeaderID(1) == 1
	})
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	// Read moments ago, before PD knew partition 1.
	n.confVerDir, n.confVerDirAt = pd.NewDirectory(), time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waitFor(t, "the count to be adopted", func() bool {
		n.adoptConfVers(ctx, c)
		return !g.ConfVerProvisional()
	})
	if got := g.ConfVer(); got != 5 {
		t.Errorf("conf_ver = %d, want PD's 5", got)
	}
}

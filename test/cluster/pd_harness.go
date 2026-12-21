package clustertest

import (
	"net"
	"testing"
	"time"

	"triegraph/internal/pd"
)

// PDCluster is an in-process PD over real loopback gRPC.
type PDCluster struct {
	cfgs  map[uint64]pd.Config
	nodes map[uint64]*pd.Node
	cli   *pd.Client
}

// StartPD brings up a PD cluster and waits for it to elect. Each opt
// adjusts every PD node's configuration before it opens.
func StartPD(t *testing.T, nodes int, opts ...func(*pd.Config)) *PDCluster {
	t.Helper()
	// Reserved with their sockets held open — see reservePort. PD peers
	// need each other's addresses before any of them starts, so the
	// addresses cannot come from binding :0 and reading back.
	addrs := map[uint64]string{}
	lis := map[uint64]net.Listener{}
	for i := 1; i <= nodes; i++ {
		addrs[uint64(i)], lis[uint64(i)] = reservePort(t)
	}
	c := &PDCluster{cfgs: map[uint64]pd.Config{}, nodes: map[uint64]*pd.Node{}}
	for id := range addrs {
		c.cfgs[id] = pd.Config{
			NodeID: id, Addr: addrs[id], Listener: lis[id], Peers: addrs,
			RaftDir: t.TempDir(),
			// 100ms ticks give a 1s election timeout (ElectionTick is 10),
			// matching the store harness for the same reason it is set
			// there: at 20ms the timeout is 200ms, which a bare-quorum
			// group under -race on a loaded CI runner exceeds on an
			// ordinary scheduling hiccup. CheckQuorum then makes the
			// leader resign, and until the next election every PD replica
			// answers Unavailable.
			//
			// That is what failed CI on the merge of PR #34:
			// TestSharedRouterNeverServesAStaleRead bootstrapped PD
			// successfully -- so a leader existed -- and then died on a
			// later timestamp request with "pd: no PD could serve the
			// request: no leader elected yet", in a test that never
			// touches PD after bootstrap. The store cluster it shares a
			// process with was mid-restart at the time, which is exactly
			// the sort of burst that starves a 200ms budget.
			TickMS: 100,
			// Short enough that a test exercises several window extensions,
			// long enough that it is not one Raft write per timestamp.
			SaveInterval: 200 * time.Millisecond,
		}
		cfg := c.cfgs[id]
		for _, opt := range opts {
			opt(&cfg)
		}
		c.cfgs[id] = cfg
	}
	for id := range addrs {
		c.open(t, id)
	}
	t.Cleanup(c.Stop)

	cli, err := pd.NewClient(addrs, pd.ClientOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	c.cli = cli
	Eventually(t, "PD to elect", func() bool { return c.LeaderID() != 0 })
	return c
}

func (c *PDCluster) open(t *testing.T, id uint64) {
	t.Helper()
	n, err := pd.Open(c.cfgs[id])
	if err != nil {
		t.Fatalf("open PD %d: %v", id, err)
	}
	// The node owns the reserved listener now and will close it. Clear it
	// so Restart binds Addr afresh rather than handing over a closed socket.
	cfg := c.cfgs[id]
	cfg.Listener = nil
	c.cfgs[id] = cfg
	c.nodes[id] = n
}

func (c *PDCluster) Client() *pd.Client { return c.cli }

func (c *PDCluster) LeaderID() uint64 {
	for id, n := range c.nodes {
		if n.IsLeader() {
			return id
		}
	}
	return 0
}

func (c *PDCluster) Node(id uint64) *pd.Node { return c.nodes[id] }

// Kill stops a PD replica. As in the store harness, this closes the store
// rather than sending a signal — restart and log replay, not kill -9.
func (c *PDCluster) Kill(id uint64) {
	if n, ok := c.nodes[id]; ok {
		_ = n.Close()
		delete(c.nodes, id)
	}
}

func (c *PDCluster) Restart(t *testing.T, id uint64) {
	t.Helper()
	c.Kill(id)
	c.open(t, id)
}

func (c *PDCluster) Stop() {
	if c.cli != nil {
		_ = c.cli.Close()
		c.cli = nil
	}
	for id, n := range c.nodes {
		_ = n.Close()
		delete(c.nodes, id)
	}
}

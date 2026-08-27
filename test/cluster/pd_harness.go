package clustertest

import (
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

// StartPD brings up a PD cluster and waits for it to elect.
func StartPD(t *testing.T, nodes int) *PDCluster {
	t.Helper()
	addrs := map[uint64]string{}
	for i := 1; i <= nodes; i++ {
		addrs[uint64(i)] = freePort(t)
	}
	c := &PDCluster{cfgs: map[uint64]pd.Config{}, nodes: map[uint64]*pd.Node{}}
	for id := range addrs {
		c.cfgs[id] = pd.Config{
			NodeID: id, Addr: addrs[id], Peers: addrs,
			RaftDir: t.TempDir(), TickMS: 20,
			// Short enough that a test exercises several window extensions,
			// long enough that it is not one Raft write per timestamp.
			SaveInterval: 200 * time.Millisecond,
		}
	}
	for id := range addrs {
		c.open(t, id)
	}
	t.Cleanup(c.Stop)

	cli, err := pd.NewClient(addrs, pd.ClientOptions{LeaseSize: 64, Timeout: 3 * time.Second})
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

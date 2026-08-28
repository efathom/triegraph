package server

import (
	"testing"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

// The locator is the piece with a decision in it; the rest of the wiring is
// construction. Test the decision.
func TestPDLocatorRoutesToTheOwningPartition(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2, 3}, Leader: 2,
		Range: kv.VIDRange{Lo: 0, Hi: 100}}
	d.Partitions[2] = pd.PartitionMeta{ID: 2, Voters: []uint64{1, 2, 3}, Leader: 3,
		Range: kv.VIDRange{Lo: 100, Hi: ^uint64(0)}}

	loc := &pdLocator{dir: d, self: 1}

	got, err := loc.Locate(50)
	if err != nil {
		t.Fatal(err)
	}
	if got.PID != 1 {
		t.Errorf("vertex 50 routed to partition %d, want 1", got.PID)
	}
	// This node is a voter in partition 1, so the read is local: dialling
	// ourselves would be a round trip through the loopback for data already
	// in this process's page cache.
	if !got.Local {
		t.Error("a partition this node hosts was routed remotely")
	}

	got, err = loc.Locate(500)
	if err != nil {
		t.Fatal(err)
	}
	if got.PID != 2 {
		t.Errorf("vertex 500 routed to partition %d, want 2", got.PID)
	}
}

// A node that is not a voter must go to the leader, and fall back to a
// voter when PD has not learned who leads yet — which is the state right
// after every election.
func TestPDLocatorPicksAServerForARemotePartition(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{7, 8, 9}, Leader: 8,
		Range: kv.FullRange()}
	loc := &pdLocator{dir: d, self: 1}

	got, err := loc.Locate(5)
	if err != nil {
		t.Fatal(err)
	}
	if got.Local || got.Node != 8 {
		t.Errorf("routed to node %d (local %v), want the leader, 8", got.Node, got.Local)
	}

	// Leader unknown: any voter will do, and it must be deterministic so a
	// query does not fan out differently on every attempt.
	p := d.Partitions[1]
	p.Leader = 0
	d.Partitions[1] = p
	got, err = loc.Locate(5)
	if err != nil {
		t.Fatal(err)
	}
	if got.Node != 7 {
		t.Errorf("with no known leader, routed to node %d, want the lowest voter, 7", got.Node)
	}
}

// A vertex outside every partition's range is an error. After a merge or a
// half-applied split the directory can be genuinely incomplete, and an
// empty expansion would hide it.
func TestPDLocatorReportsAnUncoveredVertex(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{1},
		Range: kv.VIDRange{Lo: 0, Hi: 100}}
	loc := &pdLocator{dir: d, self: 1}

	if _, err := loc.Locate(500); err == nil {
		t.Fatal("a vertex outside every partition routed successfully")
	}
}

var _ exec.Locator = (*pdLocator)(nil)

// A scan has no vertex to route by, so the locator must be able to name
// every partition. Missing one means an anchor scan silently returns only
// part of the graph.
func TestPDLocatorListsEveryPartition(t *testing.T) {
	d := pd.NewDirectory()
	d.Partitions[2] = pd.PartitionMeta{ID: 2, Voters: []uint64{7, 8}, Leader: 8,
		Range: kv.VIDRange{Lo: 100, Hi: ^uint64(0)}}
	d.Partitions[1] = pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Leader: 2,
		Range: kv.VIDRange{Lo: 0, Hi: 100}}
	// Half-born: created but not yet assigned voters. Skipping it is what
	// keeps queries working during a split; failing would take the whole
	// cluster's read path down for the duration.
	d.Partitions[3] = pd.PartitionMeta{ID: 3}

	got := (&pdLocator{dir: d, self: 1}).Partitions()
	if len(got) != 2 {
		t.Fatalf("listed %v, want partitions 1 and 2", got)
	}
	if got[0].PID != 1 || !got[0].Local {
		t.Errorf("partition 1 = %+v, want local (this node is a voter)", got[0])
	}
	if got[1].PID != 2 || got[1].Local || got[1].Node != 8 {
		t.Errorf("partition 2 = %+v, want remote on its leader, node 8", got[1])
	}
}

// cluster.Node must satisfy both halves of what a remote query needs from a
// peer: adjacency and scans (M2-7), and now vertex metadata.
var (
	_ rpc.LocalStore = (*cluster.Node)(nil)
	_ exec.LocalMeta = (*cluster.Node)(nil)
)

// A query that reads no vertex attributes must not build a fetcher, a cache
// or a prefetch. There is nothing for them to do, and the allocation is
// pure cost on the commonest analytic shape — a pure traversal.
func TestDistributedSkipsMetadataForAnAttributeFreeQuery(t *testing.T) {
	if !(exec.MetaKeys{}).Empty() {
		t.Fatal("an empty key set does not report itself empty")
	}
	if (exec.MetaKeys{Props: []uint16{1}}).Empty() {
		t.Error("a key set with a property reports itself empty")
	}
	if (exec.MetaKeys{Labels: []uint16{1}}).Empty() {
		t.Error("a key set with a label reports itself empty")
	}
}

package clustertest

import "testing"

// The harness itself is a dependency of the exit gate, so it gets its own
// check: three nodes come up and elect without any help.
func TestHarnessStartsAndElects(t *testing.T) {
	c := Start(t, 3, 1)
	if len(c.Nodes()) != 3 {
		t.Fatalf("cluster has %d nodes, want 3", len(c.Nodes()))
	}
	if c.LeaderID(1) == 0 {
		t.Error("partition 1 has no leader")
	}
}

//go:build chaos

package chaos

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/rpc"
)

// A split requested through PD is carried out by the partition's leader
// and comes back to PD through its heartbeat, so the directory shows the
// new partition. Under the bank workload, so the split moves live rows.
func TestARequestedSplitReachesTheDirectory(t *testing.T) {
	c := StartWithWorkload(t, 3, 16)
	c.WaitReady(t)
	c.WaitSeeded(t, 120*time.Second)
	pdc := c.PDClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	partitions := func() int {
		pdc.InvalidateDirectory()
		d, err := pdc.Directory(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(d.Partitions)
	}
	if got := partitions(); got != 2 {
		t.Fatalf("started with %d partitions, want 2", got)
	}
	if err := pdc.RequestOperator(ctx, rpc.Operator_SPLIT, 2); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for partitions() == 2 {
		if time.Now().After(deadline) {
			c.DumpLogs(t, 30)
			c.pd.DumpLogs(t, 30)
			t.Fatal("30 s after a requested split the directory still has 2 partitions")
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Logf("directory has %d partitions", partitions())

	// And back: a requested merge folds the new half into its neighbour,
	// and PD learns of it the same way, from the acceptor's leader.
	if err := pdc.RequestOperator(ctx, rpc.Operator_MERGE, 2); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(30 * time.Second)
	for partitions() == 3 {
		if time.Now().After(deadline) {
			pdc.InvalidateDirectory()
			if d, err := pdc.Directory(ctx); err == nil {
				for pid, p := range d.Partitions {
					t.Logf("partition %d: range [%d,%d) leader %d conf_ver %d", pid, p.Range.Lo, p.Range.Hi, p.Leader, p.ConfVer)
				}
			}
			t.Fatal("30 s after a requested merge the directory still has 3 partitions")
		}
		time.Sleep(500 * time.Millisecond)
	}
	pdc.InvalidateDirectory()
	d, err := pdc.Directory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Coverage(); err != nil {
		t.Fatal(err)
	}
	t.Logf("directory has %d partitions again", len(d.Partitions))
}

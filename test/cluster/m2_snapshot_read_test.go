package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// THE point of the snapshot-reads work: a query reads every partition it
// touches as of ONE timestamp, so it cannot see a write that landed on
// one partition while it was reading another.
//
// WHAT THIS DOES AND DOES NOT GATE. It asserts the mechanism end to end:
// take a timestamp, write to both partitions after it, and check that a
// read at that timestamp sees neither write while a read at latest sees
// both. It does NOT construct the race itself. Doing that would need a
// write that lands atomically on two partitions -- otherwise "saw one and
// not the other" is a legitimate observation of a real intermediate state
// rather than an inconsistency -- and the engine does not write through
// 2PC. The mechanism is what fixes the race; this is the mechanism.
func TestAReadAtATimestampSpansPartitionsConsistently(t *testing.T) {
	const parts = 2
	// PD first: a managed multi-partition cluster needs timestamps that
	// order across partitions before it can take its first write, and the
	// harness's own range setup is a write.
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(parts)); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, parts, WithManagedStore(), WithPD(p))

	// A vid inside each partition's own range: a write outside it is
	// refused, which would fail this test for a reason that has nothing
	// to do with timestamps.
	key := func(pid uint32) []byte {
		lo, _ := ShardBounds(int(pid-1), parts).Lo, 0
		return kv.VertexPropKey(pid, lo+900, 1)
	}

	for pid := uint32(1); pid <= parts; pid++ {
		leader := c.Leader(pid)
		if err := leader.Write(ctx, pid, func(x *kv.Txn) error {
			return x.Set(key(pid), []byte("before"))
		}); err != nil {
			t.Fatal(err)
		}
	}

	// One timestamp, taken above every "before" and below every "after".
	ts, err := c.Leader(1).CommitTSForTest(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}

	for pid := uint32(1); pid <= parts; pid++ {
		leader := c.Leader(pid)
		if err := leader.Write(ctx, pid, func(x *kv.Txn) error {
			return x.Set(key(pid), []byte("after"))
		}); err != nil {
			t.Fatal(err)
		}
	}

	// At ts, EVERY partition shows its pre-ts state. One partition showing
	// "after" is the inconsistency this exists to remove.
	for pid := uint32(1); pid <= parts; pid++ {
		var got []byte
		if err := c.Leader(pid).ReadAt(ts, pid, func(x *kv.Txn) error {
			v, err := x.Get(key(pid))
			got = append([]byte(nil), v...)
			return err
		}); err != nil {
			t.Fatalf("partition %d: %v", pid, err)
		}
		if string(got) != "before" {
			t.Errorf("partition %d read %q at ts %d, want \"before\": the read saw a "+
				"write committed after its timestamp", pid, got, ts)
		}
	}

	// And at latest every partition shows the newer value, so the test
	// cannot pass on a cluster that simply lost the second round of writes.
	for pid := uint32(1); pid <= parts; pid++ {
		var got []byte
		if err := c.Leader(pid).Read(pid, func(x *kv.Txn) error {
			v, err := x.Get(key(pid))
			got = append([]byte(nil), v...)
			return err
		}); err != nil {
			t.Fatalf("partition %d: %v", pid, err)
		}
		if string(got) != "after" {
			t.Errorf("partition %d read %q at latest, want \"after\"", pid, got)
		}
	}
}

package clustertest

import (
	"context"
	"testing"
	"time"

	"triegraph/internal/pd"
	"triegraph/internal/rpc"
)

func pdCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 60*time.Second)
}

// GATE (a): a 3-node PD elects and serves timestamps.
func TestPDElectsAndServesTimestamps(t *testing.T) {
	c := StartPD(t, 3)
	ctx, cancel := pdCtx(t)
	defer cancel()

	var prev uint64
	for i := 0; i < 500; i++ {
		ts, err := c.Client().Timestamp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ts <= prev {
			t.Fatalf("timestamp %d did not exceed %d", ts, prev)
		}
		prev = ts
	}
}

// GATE (b): THE test. Timestamps stay strictly increasing across a PD
// leader failure.
//
// This is the one failure in the whole plan that is silent. A rewound clock
// does not error, does not log, and does not stop — it corrupts every
// transaction that already committed against the timestamps it re-issues.
func TestTimestampsAreMonotonicAcrossPDFailover(t *testing.T) {
	c := StartPD(t, 3)
	ctx, cancel := pdCtx(t)
	defer cancel()

	var prev uint64
	take := func(n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			ts, err := c.Client().Timestamp(ctx)
			if err != nil {
				// A brief unavailability around the election is expected;
				// a REWIND is not. Retry rather than fail.
				time.Sleep(20 * time.Millisecond)
				continue
			}
			if ts <= prev {
				t.Fatalf("timestamp %d did not exceed %d — the oracle rewound", ts, prev)
			}
			prev = ts
		}
	}

	take(300)
	beforeKill := prev

	old := c.LeaderID()
	if old == 0 {
		t.Fatal("no PD leader to kill")
	}
	c.Kill(old)
	Eventually(t, "a new PD leader", func() bool {
		id := c.LeaderID()
		return id != 0 && id != old
	})

	take(300)
	if prev <= beforeKill {
		t.Fatalf("after failover the highest timestamp %d does not exceed the pre-failover %d",
			prev, beforeKill)
	}
	lead := c.Node(c.LeaderID())
	if w := lead.State().Watermark(); pd.Physical(prev) >= w {
		t.Errorf("issued physical %d at or beyond the new leader's watermark %d",
			pd.Physical(prev), w)
	}
}

// GATE (c): the directory survives a PD failover.
func TestDirectorySurvivesPDFailover(t *testing.T) {
	c := StartPD(t, 3)
	ctx, cancel := pdCtx(t)
	defer cancel()

	if _, err := c.Client().Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"}, {Id: 3, Addr: "s3"}},
		Partitions: []*rpc.PartitionMetaPb{
			{Id: 1, Voters: []uint64{1, 2, 3}},
			{Id: 2, Voters: []uint64{1, 2, 3}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	before, err := c.Client().RefreshDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}

	old := c.LeaderID()
	c.Kill(old)
	Eventually(t, "a new PD leader", func() bool {
		id := c.LeaderID()
		return id != 0 && id != old
	})

	var after *pd.Directory
	Eventually(t, "the new leader to serve the directory", func() bool {
		d, err := c.Client().RefreshDirectory(ctx)
		if err != nil {
			return false
		}
		after = d
		return true
	})
	if len(after.Partitions) != len(before.Partitions) {
		t.Fatalf("directory has %d partitions after failover, had %d",
			len(after.Partitions), len(before.Partitions))
	}
	for pid, p := range before.Partitions {
		q, ok := after.Partitions[pid]
		if !ok {
			t.Fatalf("partition %d vanished across failover", pid)
		}
		if q.ConfVer != p.ConfVer || len(q.Voters) != len(p.Voters) {
			t.Errorf("partition %d = %+v after failover, was %+v", pid, q, p)
		}
	}
}

// GATE (d): PD notices an under-replicated partition and says what to do
// about it. This is the difference between a metadata store and a control
// plane.
func TestPDSchedulesRepairForUnderReplication(t *testing.T) {
	c := StartPD(t, 1)
	ctx, cancel := pdCtx(t)
	defer cancel()

	if _, err := c.Client().Bootstrap(ctx, &rpc.BootstrapRequest{
		Stores: []*rpc.StorePb{
			{Id: 1, Addr: "s1"}, {Id: 2, Addr: "s2"},
			{Id: 3, Addr: "s3"}, {Id: 4, Addr: "s4"},
		},
		// Two voters where the policy wants three.
		Partitions: []*rpc.PartitionMetaPb{{Id: 1, Voters: []uint64{1, 2}}},
	}); err != nil {
		t.Fatal(err)
	}

	var ops []*rpc.Operator
	Eventually(t, "PD to schedule a repair", func() bool {
		for _, id := range []uint64{1, 2, 3, 4} {
			got, err := c.Client().Heartbeat(ctx, &rpc.StoreHeartbeatRequest{
				Store: &rpc.StorePb{Id: id, Addr: "s"},
			})
			if err != nil {
				return false
			}
			if len(got) > 0 {
				ops = got
				return true
			}
		}
		return false
	})

	if ops[0].GetKind() != rpc.Operator_ADD_REPLICA {
		t.Fatalf("PD scheduled %v, want ADD_REPLICA", ops[0].GetKind())
	}
	if tgt := ops[0].GetTarget(); tgt != 3 && tgt != 4 {
		t.Errorf("target %d already holds a replica", tgt)
	}
	if ops[0].GetConfVer() == 0 {
		t.Error("the operator carries no epoch, so a store cannot detect it as stale")
	}
}

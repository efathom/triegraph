package clustertest

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

func balKey(id uint64) []byte { return kv.VertexStubKey(1, id) }
func encBalance(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v))
}
func decBalance(b []byte) int64 { return int64(binary.BigEndian.Uint64(b)) }

// REGRESSION: a snapshot read must never be served from a replica that has
// not applied everything committed at or below its read timestamp.
//
// ClusterRouter.Get used to call Node.Read directly — a LOCAL read with no
// barrier, though raftx.Group.ReadIndexWait existed for exactly this. So
// which replica answered decided what a "snapshot" contained. Measured
// before the fix: a read at read_ts returned 100 when 600 had been
// committed below that timestamp.
//
// It is worse than a read anomaly. A transfer is read-modify-write, so a
// stale base is written back — and prewrite does not object, because its
// conflict check looks for commits AFTER start_ts while the missed one
// committed before. That is a lost update, and in a bank workload it is
// money appearing or vanishing.
func TestASnapshotReadIsNeverServedStale(t *testing.T) {
	c := Start(t, 3, 1)
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if _, err := p.Client().Bootstrap(ctx, bootstrapFor(1)); err != nil {
		t.Fatal(err)
	}
	c.WaitForLeader(t, 1)
	leader := c.LeaderID(1)
	var lagger uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != leader {
			lagger = id
			break
		}
	}

	writer := txn.NewCoordinator(p.Client(),
		&txn.ClusterRouter{Node: c.Node(leader), PD: p.Client()}, 10_000)
	key := balKey(1)
	setTo := func(v int64) {
		tx, err := writer.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		tx.Set(key, encBalance(v))
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	setTo(100)
	// Take a replica out, move the value on without it, and bring it back
	// behind. Killing it is the bluntest way to make a replica lag; a slow
	// disk or a partition does the same thing.
	c.Kill(lagger)
	for i := 2; i <= 6; i++ {
		setTo(int64(100 * i))
	}
	c.Restart(t, lagger)

	// Read through the node that just came back, before it can catch up.
	stale := txn.NewCoordinator(p.Client(),
		&txn.ClusterRouter{Node: c.Node(lagger), PD: p.Client()}, 10_000)
	rd, err := stale.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, ok, err := rd.Get(ctx, key)
	if err != nil {
		// Acceptable: the barrier refused rather than answering from a
		// replica that had not caught up. Refusing is the correct failure —
		// the caller can retry, where a stale answer is silently wrong.
		t.Logf("read refused rather than served stale: %v", err)
		return
	}
	if !ok {
		t.Fatalf("the key was reported absent though 600 was committed at a "+
			"timestamp below this read's (%d)", rd.StartTS())
	}
	if got := decBalance(b); got != 600 {
		t.Errorf("STALE READ: a snapshot read at read_ts %d returned %d, but "+
			"600 was committed before that timestamp", rd.StartTS(), got)
	}
}

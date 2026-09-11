package server

import (
	"context"
	"testing"

	"triegraph/internal/kv"
)

// A Ring built while writes are landing must represent ONE moment.
//
// RebuildSnapshot scans the whole keyspace, and on a managed store a scan
// with no timestamp reads each key at whatever was latest when it reached
// it. The result is a graph that never existed: edge A as of one instant,
// edge B as of another. That is precisely the inconsistency this whole
// change removes from queries, and leaving it in the snapshot would hand
// it to every analytics run instead.
func TestTheRingIsBuiltAtASingleTimestamp(t *testing.T) {
	n, err := Open(Options{Dir: t.TempDir(), PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	// Two edges written at DIFFERENT timestamps. A snapshot taken between
	// them must contain the first and not the second.
	if err := n.Store().ApplyOpsAt(10, []kv.Op{
		{Key: kv.AdjOutKey(1, 1, 7, 2, 0), Val: nil},
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.Store().ApplyOpsAt(30, []kv.Op{
		{Key: kv.AdjOutKey(1, 1, 7, 3, 0), Val: nil},
	}); err != nil {
		t.Fatal(err)
	}

	if err := n.RebuildSnapshotAt(context.Background(), 20); err != nil {
		t.Fatal(err)
	}
	if got := n.SnapshotEdges(); got != 1 {
		t.Errorf("a snapshot at ts 20 holds %d edges, want 1: it must contain the "+
			"edge written at 10 and not the one written at 30", got)
	}
}

// At latest it sees everything, so the test above cannot pass on a
// snapshot that simply failed to read.
func TestTheRingAtLatestSeesEveryEdge(t *testing.T) {
	n, err := Open(Options{Dir: t.TempDir(), PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	for i, ts := range []uint64{10, 30} {
		if err := n.Store().ApplyOpsAt(ts, []kv.Op{
			{Key: kv.AdjOutKey(1, 1, 7, uint64(2+i), 0), Val: nil},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.RebuildSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := n.SnapshotEdges(); got != 2 {
		t.Errorf("a snapshot at latest holds %d edges, want 2", got)
	}
}

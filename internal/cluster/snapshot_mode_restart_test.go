package cluster

import (
	"errors"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
)

// A snapshot this replica cannot install -- here, from a replica in the
// other store mode -- stops its group and is NOT persisted, so the node
// still opens afterwards with that partition running.
//
// Persisted before the check, the truncation point it carries would make
// every restart re-install it, fail again, and abort Open: one mis-moded
// replica would keep every partition on the node down for good.
func TestARefusedSnapshotIsNotPersistedAndTheNodeRestarts(t *testing.T) {
	var cfg Config
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		cfg = *c
	})
	g, err := n.group(1)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := encodeSnapshotBatch(1, []kv.Op{{Key: []byte("\x00\x00\x00\x01row"), Val: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	// A leader of a later term catches this replica up with an unversioned
	// snapshot, which a managed replica must refuse.
	if err := g.Step(&raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(100),
		Snapshot: &raftpb.Snapshot{
			Data: plain,
			Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(50), Term: proto.Uint64(100),
				ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the group stopped on the mismatch", func() bool { return g.Err() != nil })
	if err := g.Err(); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("group stopped with %v, want ErrModeMismatch", err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	n2, err := Open(cfg)
	if err != nil {
		t.Fatalf("the node did not reopen after refusing a snapshot: %v", err)
	}
	t.Cleanup(func() { _ = n2.Close() })
	g2, err := n2.group(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := g2.Err(); err != nil {
		t.Fatalf("partition 1 restarted stopped: %v", err)
	}
	if err := n2.Campaign(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 1 leads again", func() bool { return n2.LeaderID(1) == 1 })
}

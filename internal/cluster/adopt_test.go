package cluster

import (
	"errors"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// unhostedNode opens node 4, which its configuration lists in no
// partition: a store a cluster has just been given, before PD places
// anything on it.
func unhostedNode(t *testing.T) *Node {
	t.Helper()
	n, err := Open(Config{
		NodeID: 4,
		Addr:   "127.0.0.1:0",
		Peers: map[uint64]string{
			1: "127.0.0.1:1", 2: "127.0.0.1:1", 3: "127.0.0.1:1", 4: "127.0.0.1:0",
		},
		RaftDir:      t.TempDir(),
		DataDir:      t.TempDir(),
		Partitions:   map[uint32]Partition{1: {Voters: []uint64{1, 2, 3}}},
		TickMS:       5,
		ManagedStore: StoreMode(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if n.Hosts(1) {
		t.Fatal("node 4 hosts partition 1 before anything added it")
	}
	return n
}

func raftMsg(typ raftpb.MessageType, from, to, term uint64) *raftpb.Message {
	return &raftpb.Message{
		Type: &typ, From: proto.Uint64(from), To: proto.Uint64(to), Term: proto.Uint64(term),
		LogTerm: proto.Uint64(0), Index: proto.Uint64(0), Commit: proto.Uint64(0),
	}
}

// A store PD adds a replica to (ADD_REPLICA, MOVE_REPLICA) hears of it
// first from the partition's leader. It must start the group then: no
// configuration it was given lists the partition, and nothing else will
// ever start it, so the leader's appends and copies would go nowhere and
// the new voter would never catch up.
func TestALeaderMessageStartsTheGroupOnAStoreAddedToIt(t *testing.T) {
	for _, typ := range []raftpb.MessageType{raftpb.MessageType_MsgHeartbeat, raftpb.MessageType_MsgApp} {
		t.Run(typ.String(), func(t *testing.T) {
			n := unhostedNode(t)
			if err := n.Deliver(1, raftMsg(typ, 1, 4, 5)); err != nil {
				t.Fatalf("Deliver(%v) on a store added to partition 1 = %v", typ, err)
			}
			if !n.Hosts(1) {
				t.Fatalf("the store does not host partition 1 after its leader's %v", typ)
			}
		})
	}
}

// Only a leader adds a replica. A vote request, or a message addressed to
// another node, says nothing about this store's membership, and starting
// a group on one would leave an empty replica nobody added.
func TestOnlyALeaderMessageToThisStoreStartsAGroup(t *testing.T) {
	for name, m := range map[string]*raftpb.Message{
		"a vote request":       raftMsg(raftpb.MessageType_MsgVote, 1, 4, 5),
		"a pre-vote request":   raftMsg(raftpb.MessageType_MsgPreVote, 1, 4, 5),
		"addressed elsewhere":  raftMsg(raftpb.MessageType_MsgHeartbeat, 1, 2, 5),
		"from no one":          raftMsg(raftpb.MessageType_MsgHeartbeat, 0, 4, 5),
		"from no term (local)": raftMsg(raftpb.MessageType_MsgHeartbeat, 1, 4, 0),
	} {
		t.Run(name, func(t *testing.T) {
			n := unhostedNode(t)
			if err := n.Deliver(1, m); !errors.Is(err, ErrNotHosted) {
				t.Fatalf("Deliver = %v, want ErrNotHosted", err)
			}
			if n.Hosts(1) {
				t.Fatal("the message started a group")
			}
		})
	}
}

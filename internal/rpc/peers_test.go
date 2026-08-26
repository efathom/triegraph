package rpc

import (
	"errors"
	"testing"
)

func testRegistry(t *testing.T) *Registry {
	t.Helper()
	// These addresses are never connected to: grpc.NewClient is lazy, so a
	// registry can be exercised without anything listening.
	r, err := NewRegistry(1, map[uint64]string{
		1: "127.0.0.1:7001",
		2: "127.0.0.1:7002",
		3: "127.0.0.1:7003",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// One ClientConn per peer, reused. A second dial would mean a second TCP
// connection per batch and no multiplexing at all.
func TestPeerIsMemoized(t *testing.T) {
	r := testRegistry(t)
	a, err := r.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Error("Peer(2) returned two different connections")
	}
	if a.Client() == nil {
		t.Error("Peer has no client")
	}
}

// Sending to yourself is a bug in the caller, not a network operation. raft
// never asks for it — messages to self are handled in-process — so if it
// happens, something has mis-routed.
func TestPeerRefusesSelf(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(1); !errors.Is(err, ErrSelf) {
		t.Errorf("Peer(self) = %v, want ErrSelf", err)
	}
}

func TestPeerRejectsUnknownID(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(99); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("Peer(99) = %v, want ErrUnknownPeer", err)
	}
}

// IDs is what the transport iterates to start its per-peer senders, so it
// must exclude self or the node opens a stream to itself.
func TestIDsExcludesSelf(t *testing.T) {
	r := testRegistry(t)
	ids := r.IDs()
	if len(ids) != 2 {
		t.Fatalf("IDs = %v, want two peers", ids)
	}
	for _, id := range ids {
		if id == 1 {
			t.Error("IDs included self")
		}
	}
}

// A registry that does not know where it is cannot route anything.
func TestNewRegistryValidates(t *testing.T) {
	if _, err := NewRegistry(0, map[uint64]string{1: "a"}); err == nil {
		t.Error("a zero node id was accepted")
	}
	if _, err := NewRegistry(1, map[uint64]string{1: ""}); err == nil {
		t.Error("an empty address was accepted")
	}
	if _, err := NewRegistry(1, nil); err == nil {
		t.Error("a registry with no address for self was accepted")
	}
}

// Close must be safe to call twice — a node's shutdown path is not always a
// single line.
func TestRegistryCloseIsIdempotent(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(2); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Errorf("second Close = %v, want nil", err)
	}
	if _, err := r.Peer(2); err == nil {
		t.Error("Peer succeeded after Close")
	}
}

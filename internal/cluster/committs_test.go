package cluster

import (
	"errors"
	"strings"
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// A managed write with no timestamp is a programming error, not a write
// at timestamp zero. Version 0 sorts below every read timestamp, so such
// a write would be invisible to every reader -- data accepted and then
// unreadable, which is the worst shape a bug can take here.
func TestAManagedWriteWithoutATimestampIsRefused(t *testing.T) {
	n := openManagedNode(t)
	err := n.applyWrite(1, 1, &rpc.WriteBatch{
		Pid: 1, Ops: []*rpc.Op{{Key: kv.VertexStubKey(1, 7), Val: []byte("v")}},
	})
	if err == nil {
		t.Fatal("a managed batch with no commit timestamp was accepted")
	}
	if !strings.Contains(err.Error(), "timestamp") {
		t.Errorf("error %q does not say what was missing", err)
	}
}

// An unmanaged replica never sees a timestamp from a proposer in its own
// mode, so a command carrying one came from a managed proposer: landing
// its rows unversioned would diverge from the replicas that versioned
// them. The apply fails (ErrModeMismatch) and lands nothing.
func TestAnUnmanagedStoreRefusesATimestampedCommand(t *testing.T) {
	n := openUnmanagedNode(t)
	err := n.applyWrite(1, 1, &rpc.WriteBatch{
		Pid: 1, CommitTs: 4242,
		Ops: []*rpc.Op{{Key: kv.VertexStubKey(1, 7), Val: []byte("v")}},
	})
	if !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("an unmanaged store applying a batch carrying a timestamp = %v, want ErrModeMismatch", err)
	}
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		if _, err := x.Get(kv.VertexStubKey(1, 7)); !errors.Is(err, kv.ErrNotFound) {
			t.Errorf("the refused batch landed: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The timestamp comes from the COMMAND, so two replicas applying the same
// command produce the same versioned keys whatever their clocks say.
func TestTheSameCommandProducesTheSameVersionsOnEveryReplica(t *testing.T) {
	a, b := openManagedNode(t), openManagedNode(t)
	cmd := &rpc.WriteBatch{
		Pid: 1, CommitTs: 4242,
		Ops: []*rpc.Op{{Key: kv.VertexStubKey(1, 7), Val: []byte("v")}},
	}
	if err := a.applyWrite(1, 1, cmd); err != nil {
		t.Fatal(err)
	}
	if err := b.applyWrite(1, 1, cmd); err != nil {
		t.Fatal(err)
	}
	// Read at the commit timestamp on both: the version must be visible
	// at exactly the same point on each.
	for name, n := range map[string]*Node{"a": a, "b": b} {
		var got []byte
		if err := n.data.ViewAt(4242, func(x *kv.Txn) error {
			v, err := x.Get(kv.VertexStubKey(1, 7))
			got = append([]byte(nil), v...)
			return err
		}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if string(got) != "v" {
			t.Errorf("%s read %q at ts 4242, want v", name, got)
		}
	}
	// And neither can see it before that timestamp.
	for name, n := range map[string]*Node{"a": a, "b": b} {
		err := n.data.ViewAt(4241, func(x *kv.Txn) error {
			_, err := x.Get(kv.VertexStubKey(1, 7))
			return err
		})
		if !errors.Is(err, kv.ErrNotFound) {
			t.Errorf("%s saw the value at ts 4241, before it was committed (err %v)", name, err)
		}
	}
}

func openManagedNode(t *testing.T) *Node {
	t.Helper()
	return newNode(t, func(c *Config) { c.ManagedStore = StoreMode(true) })
}

func openUnmanagedNode(t *testing.T) *Node { return singleNode(t) }

func readKey(t *testing.T, n *Node, key []byte) []byte {
	t.Helper()
	var out []byte
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(key)
		out = append([]byte(nil), v...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

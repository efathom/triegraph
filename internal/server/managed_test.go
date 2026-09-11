package server

import (
	"context"
	"testing"

	"triegraph/internal/kv"
)

// A single-node managed store writes with a local timestamp counter.
// There is no second partition to order against, which is exactly the
// case cluster.Node.commitTS allows the fallback for; without it a
// managed single node cannot be written to at all and cmd/bench cannot
// measure managed mode.
func TestAManagedSingleNodeCanWriteAndReadBack(t *testing.T) {
	n, err := Open(Options{Dir: t.TempDir(), PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		a, err := w.Vertex("Person", map[string]any{"name": "a"})
		if err != nil {
			return err
		}
		b, err := w.Vertex("Person", map[string]any{"name": "b"})
		if err != nil {
			return err
		}
		return w.Edge(a, "KNOWS", b)
	}); err != nil {
		t.Fatalf("a managed single node refused a write: %v", err)
	}
	if rows := runRows(t, n, "MATCH (p:Person)-[:KNOWS]->(f:Person) RETURN p.name"); rows != 1 {
		t.Errorf("%d rows, want 1", rows)
	}
}

// The counter must start above the store's existing versions, for the
// same reason cluster.Node seeds its own: a restart over data written at
// higher timestamps would otherwise stamp new writes below everything
// already there, where no current read can see them.
func TestAManagedSingleNodeRestartsAboveItsExistingVersions(t *testing.T) {
	dir := t.TempDir()
	const high = 1 << 40
	first, err := kv.Open(kv.Options{Dir: dir, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.ApplyOpsAt(high, []kv.Op{
		{Key: kv.VertexPropKey(1, 7, 1), Val: []byte("old")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	n, err := Open(Options{Dir: dir, PID: 1, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	if err := n.Write(func(x *kv.Txn) error {
		return x.Set(kv.VertexPropKey(1, 8, 1), []byte("new"))
	}); err != nil {
		t.Fatal(err)
	}
	var got []byte
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.VertexPropKey(1, 8, 1))
		got = append([]byte(nil), v...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if string(got) != "new" {
		t.Errorf("the post-restart write read back as %q; it was stamped below existing data", got)
	}
	_ = context.Background()
}

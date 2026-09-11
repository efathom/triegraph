package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
)

// SPIKE, answering the three questions the design doc is gated on.
//
// The recommendation in
// internal_docs/superpowers/specs/2026-09-10-engine-snapshot-reads-design.md
// rests on a claim about a mode nobody had switched on: M2-5 recorded that
// "managed mode conflicts with the replication path plan 1 established",
// without detail. These settle what that conflict actually was.
//
// (a) Replicas converge byte-for-byte with the commit timestamp carried in
// the replicated command rather than chosen per replica.
func TestManagedReplicasConvergeByteForByte(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore())
	writeN(t, c, 1, 50)
	Eventually(t, "replicas to converge", func() bool { return converged(t, c, 1) })
}

// (b) A read at ts must not observe a write committed after ts. This is
// the symptom the whole change exists to fix -- without it a traversal
// spanning partitions sees a write that landed mid-traversal.
func TestASnapshotReadDoesNotSeeALaterWrite(t *testing.T) {
	c := Start(t, 3, 1, WithManagedStore())
	leader := c.Leader(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	key := kv.VertexPropKey(1, 900, 1)
	if err := leader.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(key, []byte("before"))
	}); err != nil {
		t.Fatal(err)
	}
	// A timestamp taken here sits above "before" and below "after".
	ts, err := leader.CommitTSForTest(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(key, []byte("after"))
	}); err != nil {
		t.Fatal(err)
	}

	var got []byte
	if err := leader.ReadAt(ts, 1, func(x *kv.Txn) error {
		v, err := x.Get(key)
		got = append([]byte(nil), v...)
		return err
	}); err != nil && !errors.Is(err, kv.ErrNotFound) {
		t.Fatal(err)
	}
	if string(got) != "before" {
		t.Errorf("read at ts %d returned %q, want \"before\": it saw a write committed after ts", ts, got)
	}

	// And the latest read must see it, or the test would pass on a store
	// that simply lost the second write.
	if err := leader.Read(1, func(x *kv.Txn) error {
		v, err := x.Get(key)
		got = append([]byte(nil), v...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if string(got) != "after" {
		t.Errorf("the latest read returned %q, want \"after\"", got)
	}
}

package cluster

import (
	"context"
	"strings"
	"testing"

	"triegraph/internal/kv"
)

// A local counter cannot order against another partition's, so a managed
// multi-partition cluster with no PD must refuse to write rather than
// stamp versions no cross-partition read can compare. That failure is
// silent if allowed through: the write succeeds and the snapshot read it
// was supposed to support quietly returns the wrong moment.
func TestAManagedMultiPartitionClusterRefusesWithoutPD(t *testing.T) {
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.Partitions = map[uint32]Partition{
			1: {Voters: []uint64{1}},
			2: {Voters: []uint64{1}},
		}
	})
	waitFor(t, "both partitions", func() bool { return n.partitionCount() == 2 })

	_, err := n.commitTS(context.Background(), 1)
	if err == nil {
		t.Fatal("a managed two-partition node with no PD produced a commit timestamp")
	}
	if !strings.Contains(err.Error(), "PD") {
		t.Errorf("error %q does not say what is missing", err)
	}
}

// One partition has nothing to order against, so it keeps working with no
// PD. Refusing here would break every single-node deployment.
func TestASinglePartitionManagedClusterWorksWithoutPD(t *testing.T) {
	n := newNode(t, func(c *Config) { c.ManagedStore = StoreMode(true) })
	ctx := context.Background()
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		return x.Set(kv.VertexPropKey(1, 7, 1), []byte("v"))
	}); err != nil {
		t.Fatalf("a single-partition managed node could not write without PD: %v", err)
	}
}

// The fallback counter must start ABOVE whatever the store already holds.
//
// Restart a node whose data was written at high timestamps -- by PD, or
// by an earlier run -- and a counter starting from zero stamps new writes
// BELOW the existing versions. Those writes are then invisible to every
// read at a current timestamp: accepted, acknowledged, and gone.
//
// The seed is taken at open, because Badger's MaxVersion walks every
// memtable and table and is far too expensive to consult per write. So
// this has to be a genuine restart to test anything.
func TestTheFallbackCounterStartsAboveTheStoresExistingVersions(t *testing.T) {
	dataDir := t.TempDir()
	const high = 1 << 40

	// An earlier life of this store, at timestamps PD would have issued.
	first, err := kv.Open(kv.Options{Dir: dataDir, Managed: true})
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

	// The restart.
	n := newNode(t, func(c *Config) {
		c.ManagedStore = StoreMode(true)
		c.DataDir = dataDir
	})
	ts, err := n.commitTS(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if ts <= high {
		t.Fatalf("after a restart the fallback issued ts %d, at or below the store's "+
			"existing version %d; a write stamped there is invisible to every current read",
			ts, high)
	}

	// And a write at it is actually readable, which is the property the
	// number is a proxy for.
	if err := n.Write(context.Background(), 1, func(x *kv.Txn) error {
		return x.Set(kv.VertexPropKey(1, 8, 1), []byte("new"))
	}); err != nil {
		t.Fatal(err)
	}
	var got []byte
	if err := n.Read(1, func(x *kv.Txn) error {
		v, err := x.Get(kv.VertexPropKey(1, 8, 1))
		got = append([]byte(nil), v...)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if string(got) != "new" {
		t.Errorf("the post-restart write read back as %q, want \"new\"", got)
	}
}

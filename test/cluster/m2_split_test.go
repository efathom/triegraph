package clustertest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
)

// vertexReadable reports whether a vertex is visible in whichever partition
// currently holds it.
func vertexReadable(t *testing.T, c *Cluster, vid uint64) bool {
	t.Helper()
	for _, n := range c.Nodes() {
		for _, pid := range n.Partitions() {
			r, err := n.Range(pid)
			if err != nil || !r.Contains(vid) {
				continue
			}
			var found bool
			if err := n.Read(pid, func(x *kv.Txn) error {
				ok, err := x.VertexExists(pid, vid)
				found = ok
				return err
			}); err != nil {
				continue
			}
			if found {
				return true
			}
		}
	}
	return false
}

// GATE: a partition splits while the cluster is serving, and NO read fails.
//
// The wording matters. A write to a vertex whose partition changed under it
// is refused with a retryable error — that is by design, and the retry is
// asserted below. A READ must never fail, because the rows exist
// continuously: they are written to the new partition before they are
// deleted from the old.
func TestSplitUnderLiveTrafficLosesNoReads(t *testing.T) {
	c := Start(t, 3, 1)

	const cut = 1 << 62
	seeded := []uint64{1, 2, 3, cut + 1, cut + 2, cut + 3}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, v := range seeded {
		leader := c.Leader(1)
		if err := leader.Write(ctx, 1, func(x *kv.Txn) error {
			return x.CreateVertex(1, v, []uint16{7})
		}); err != nil {
			t.Fatalf("seed %d: %v", v, err)
		}
	}
	Eventually(t, "seed to converge", func() bool { return converged(t, c, 1) })

	var reads, readFailures atomic.Uint64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, v := range seeded {
				reads.Add(1)
				if !vertexReadable(t, c, v) {
					readFailures.Add(1)
				}
			}
		}
	}()

	// Read before, during and after. A split is sub-second, so without the
	// bracketing windows the loop can complete a single pass and prove
	// nothing about what happens while the range is moving.
	time.Sleep(100 * time.Millisecond)
	c.SplitPartition(t, 1, 2, cut)
	time.Sleep(100 * time.Millisecond)

	close(stop)
	wg.Wait()

	if n := reads.Load(); n < 100 {
		t.Fatalf("only %d reads ran during the split; the test proved nothing", n)
	}
	if n := readFailures.Load(); n != 0 {
		t.Errorf("%d of %d reads could not find a seeded vertex during the split",
			n, reads.Load())
	}
}

// Every replica of BOTH partitions holds the same bytes afterwards.
func TestReplicasAgreeAfterASplit(t *testing.T) {
	c := Start(t, 3, 1)
	writeN(t, c, 1, 30)
	Eventually(t, "convergence", func() bool { return converged(t, c, 1) })

	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)

	for _, pid := range []uint32{1, 2} {
		pid := pid
		Eventually(t, "replicas to agree after the split", func() bool {
			return converged(t, c, pid)
		})
		nodes := c.Nodes()
		want := dump(t, nodes[0], pid)
		for _, n := range nodes[1:] {
			sameBytes(t, "after split", want, dump(t, n, pid))
		}
	}
}

// A write routed on a stale directory is REFUSED, retryably — and a client
// that re-routes gets through.
func TestStaleRoutedWriteIsRetryable(t *testing.T) {
	c := Start(t, 3, 1)
	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	leader := c.Leader(1)
	err := leader.Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, cut+50, []uint16{7})
	})
	if err == nil {
		t.Fatal("the old partition accepted a vertex it no longer owns")
	}
	if !errors.Is(err, cluster.ErrOutOfRange) {
		t.Fatalf("error = %v, want a retryable out-of-range refusal", err)
	}

	c.WaitForLeader(t, 2)
	target := c.Leader(2)
	if err := target.Write(ctx, 2, func(x *kv.Txn) error {
		return x.CreateVertex(2, cut+50, []uint16{7})
	}); err != nil {
		t.Errorf("the correctly routed write failed: %v", err)
	}
}

// Merge puts it back, and the cluster still agrees.
func TestMergeRestoresOnePartition(t *testing.T) {
	c := Start(t, 3, 1)
	writeN(t, c, 1, 20)
	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Leader(1)
	if err := leader.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "the merged partition to converge", func() bool {
		return converged(t, c, 1)
	})
	for _, n := range c.Nodes() {
		r, err := n.Range(1)
		if err != nil {
			t.Fatal(err)
		}
		if r != kv.FullRange() {
			t.Errorf("node holds range %+v after merge, want the whole keyspace", r)
		}
	}
}

package clustertest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

// GATE: a partition is merged away while writes are landing in it, and
// every write that was ACKNOWLEDGED is in the merged partition on every
// replica afterwards.
//
// The mechanism this guards: applyMerge copies the donor's rows from each
// acceptor replica's LOCAL copy of the donor. Without the seal, that copy
// was whatever the local donor replica had applied when the merge entry
// reached it -- behind the donor's leader by however many writes were in
// flight, and by a different amount on each replica. Those writes were
// acknowledged to the client and gone: the nemesis measured it as both a
// bank drift and replicas disagreeing at the same index. The seal is a
// point in the donor's log that every acceptor replica waits for.
func TestAMergeUnderLoadLosesNoAcknowledgedWrite(t *testing.T) {
	c := Start(t, 3, 1)
	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)
	c.WaitForLeader(t, 2)

	// Writes into the donor, as fast as they are acked, until the merge
	// has landed. Each is a vertex above the cut; acked ones are recorded.
	var (
		mu    sync.Mutex
		acked []uint64
		stop  = make(chan struct{})
		wg    sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		next := uint64(cut + 1)
		for {
			select {
			case <-stop:
				return
			default:
			}
			leader := c.Leader(2)
			if leader == nil {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			vid := next
			err := leader.Write(ctx, 2, func(x *kv.Txn) error {
				return x.CreateVertex(2, vid, []uint16{7})
			})
			cancel()
			if err == nil {
				mu.Lock()
				acked = append(acked, vid)
				mu.Unlock()
				next++
				continue
			}
			// The donor sealed (a stale-route error) or gone: the merge
			// has landed, the write
			// must go to the merged partition now. That is the client's
			// retry, and out of scope here.
			if errors.Is(err, cluster.ErrNotHosted) || pd.IsStaleRoute(err) {
				return
			}
		}
	}()

	// Let the writer get going, then merge from partition 1's leader --
	// which is not necessarily the donor's leader.
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()

	mu.Lock()
	writes := append([]uint64(nil), acked...)
	mu.Unlock()
	if len(writes) < 10 {
		t.Fatalf("only %d writes were acknowledged before the merge; the test is not exercising the window", len(writes))
	}
	t.Logf("%d writes acknowledged into the donor before the merge", len(writes))

	Eventually(t, "the merged partition to converge", func() bool { return converged(t, c, 1) })
	for _, n := range c.Nodes() {
		var missing []uint64
		if err := n.Read(1, func(x *kv.Txn) error {
			for _, vid := range writes {
				ok, err := x.VertexExists(1, vid)
				if err != nil {
					return err
				}
				if !ok {
					missing = append(missing, vid)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(missing) > 0 {
			t.Errorf("node %d: %d of %d acknowledged writes are missing from the merged partition (first: %d)",
				n.ID(), len(missing), len(writes), missing[0])
		}
	}
}

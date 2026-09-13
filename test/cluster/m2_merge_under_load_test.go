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
	"triegraph/internal/txn"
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

	// A guaranteed batch of committed writes into the donor BEFORE the
	// merge, so "acknowledged before the merge" is deterministic rather
	// than a race between the writer goroutine and how fast Merge lands --
	// on a loaded CI runner only a handful slipped in first and the test's
	// own precondition failed. The concurrent writer below still adds
	// in-flight load; the survival assertion covers both.
	var (
		mu    sync.Mutex
		acked []uint64
		stop  = make(chan struct{})
		wg    sync.WaitGroup
	)
	sctx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	for i := uint64(1); i <= 15; i++ {
		vid := cut + i
		if err := c.Leader(2).Write(sctx, 2, func(x *kv.Txn) error {
			return x.CreateVertex(2, vid, []uint16{7})
		}); err != nil {
			scancel()
			t.Fatalf("seed donor write %d: %v", vid, err)
		}
		acked = append(acked, vid)
	}
	scancel()
	wg.Add(1)
	go func() {
		defer wg.Done()
		next := uint64(cut + 16)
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

// A transactional commit that lands before the seal is copied to EVERY
// replica of the acceptor, and one that arrives after the seal is refused.
// Those two facts are consistent only because the seal freezes the donor:
// before the fence, a post-seal commit applied on the retained donor and
// never reached the acceptor, so each replica copied a different state and
// the bank total tore.
func TestATransactionalCommitSurvivesAMergeOnEveryReplica(t *testing.T) {
	c := Start(t, 3, 1)
	const cut = 1 << 62
	c.SplitPartition(t, 1, 2, cut)
	c.WaitForLeader(t, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	k := key(cut + 1)
	const startTS, commitTS = 1000, 1500
	if err := c.Leader(2).WriteTxn(ctx, 2, txn.PrewriteCommand(2,
		[]txn.Mutation{{Key: k, Value: []byte("v"), Kind: txn.KindPut}}, k, startTS, 60_000)); err != nil {
		t.Fatalf("prewrite on the donor: %v", err)
	}
	if err := c.Leader(2).WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{k}, startTS, commitTS)); err != nil {
		t.Fatalf("commit on the donor: %v", err)
	}

	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "the merged partition to converge", func() bool { return converged(t, c, 1) })

	// Every replica's acceptor holds the decision, not just the leader's.
	for _, n := range c.Nodes() {
		if err := n.Read(1, func(x *kv.Txn) error {
			rec, ts, found, err := txn.LatestWrite(x, 1, k, ^uint64(0))
			if err != nil {
				return err
			}
			if !found || rec.StartTS != startTS || ts != commitTS {
				t.Errorf("node %d: acceptor record = %+v,%d,%v; want start %d at %d",
					n.ID(), rec, ts, found, startTS, commitTS)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// A commit arriving after the seal is refused, rather than written to
	// the retained donor where no reader will look for it.
	if err := c.Node(1).WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{k}, startTS, commitTS+1)); !errors.Is(err, cluster.ErrSealed) {
		t.Errorf("post-seal commit = %v, want ErrSealed", err)
	}
}

// GATE: a replica that was DOWN during a merge catches up afterwards.
//
// Its copy of the donor must reach the seal before it can apply the merge,
// and it can only do that from the donor's peers. Dropped at merge time,
// as the donor first was, those peers were gone by the time the laggard
// asked: it waited forever, and one replica of one partition stopped
// applying for the last twenty-five minutes of a thirty-minute run. The
// donor is now retained for a window after the merge, sealed, for exactly
// this replica.
func TestAReplicaDownDuringAMergeCatchesUp(t *testing.T) {
	c := Start(t, 3, 1)
	const cut = 1 << 62
	writeN(t, c, 1, 10)
	c.SplitPartition(t, 1, 2, cut)
	c.WaitForLeader(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Rows in the donor, so the merge moves something.
	for i := uint64(1); i <= 20; i++ {
		vid := uint64(cut) + i
		if err := c.Leader(2).Write(ctx, 2, func(x *kv.Txn) error {
			return x.CreateVertex(2, vid, []uint16{7})
		}); err != nil {
			t.Fatal(err)
		}
	}

	// One replica misses the merge entirely.
	var laggard uint64 = 3
	if c.LeaderID(1) == laggard || c.LeaderID(2) == laggard {
		laggard = 2
	}
	if c.LeaderID(1) == laggard || c.LeaderID(2) == laggard {
		laggard = 1
	}
	c.Kill(laggard)
	c.WaitForLeader(t, 1)
	c.WaitForLeader(t, 2)
	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	// And more traffic after it, which the laggard must also apply.
	for i := uint64(21); i <= 30; i++ {
		vid := uint64(cut) + i
		if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
			return x.CreateVertex(1, vid, []uint16{7})
		}); err != nil {
			t.Fatal(err)
		}
	}

	c.Restart(t, laggard)
	Eventually(t, "the laggard to apply the merge and converge", func() bool {
		r, err := c.Node(laggard).Range(1)
		if err != nil || r != kv.FullRange() {
			return false
		}
		return converged(t, c, 1)
	})
	var got int
	if err := c.Node(laggard).Read(1, func(x *kv.Txn) error {
		for i := uint64(1); i <= 30; i++ {
			ok, err := x.VertexExists(1, uint64(cut)+i)
			if err != nil {
				return err
			}
			if ok {
				got++
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != 30 {
		t.Fatalf("the laggard holds %d of the 30 vertices written into and after the donor", got)
	}
}

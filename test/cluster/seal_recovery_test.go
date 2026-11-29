package clustertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
)

// GATE (Review Focus 5): a merge proposed late -- its seal is already
// past SealTimeout, so the donor leader's sweeper is aborting it at the
// same moment -- happens exactly once. Either the merge applied and the
// abort was refused, or the abort applied, the merge was refused and the
// donor was unsealed; every replica agrees which, and no row is lost.
//
// The abort and the merge are both entries in the ACCEPTOR's log, so log
// order decides between them identically on every replica. The rounds
// propose the merge just before, at, and just after the sweeper's
// deadline, so the race is run from both sides.
func TestALateMergeRacingTheSweeperHappensExactlyOnce(t *testing.T) {
	const timeout = 400 * time.Millisecond
	c := Start(t, 3, 1, WithSealTimeout(timeout))
	delays := []time.Duration{timeout - 150*time.Millisecond, timeout + 50*time.Millisecond, timeout + 250*time.Millisecond}
	cut := uint64(1 << 62)
	outcomes := map[bool]int{}
	for round, delay := range delays {
		donor := uint32(2 + round)
		c.SplitPartition(t, 1, donor, cut)
		c.WaitForLeader(t, donor)

		var vids []uint64
		wctx, wcancel := context.WithTimeout(context.Background(), 30*time.Second)
		for i := uint64(1); i <= 10; i++ {
			vid := cut + i
			if err := c.Leader(donor).Write(wctx, donor, func(x *kv.Txn) error {
				return x.CreateVertex(donor, vid, []uint16{7})
			}); err != nil {
				wcancel()
				t.Fatalf("round %d: seed %d: %v", round, vid, err)
			}
			vids = append(vids, vid)
		}
		wcancel()

		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		s, err := c.Leader(1).SealForTest(ctx, 1, donor)
		if err != nil {
			cancel()
			t.Fatalf("round %d: seal: %v", round, err)
		}
		time.Sleep(delay)
		merr := c.Leader(1).ProposeMergeForTest(ctx, 1, donor, s)
		cancel()
		merged := merr == nil
		if !merged && !errors.Is(merr, cluster.ErrMergeAborted) {
			t.Fatalf("round %d: late merge = %v, want applied or ErrMergeAborted", round, merr)
		}
		outcomes[merged]++
		t.Logf("round %d (merge after %s): merged=%v", round, delay, merged)

		holder := donor
		if merged {
			holder = 1
		} else {
			// The sweeper unseals after its abort; writes resume.
			Eventually(t, "the aborted donor to take writes", func() bool {
				l := c.Leader(donor)
				if l == nil {
					return false
				}
				vid := cut + 100
				err := l.Write(context.Background(), donor, func(x *kv.Txn) error {
					return x.CreateVertex(donor, vid, []uint16{7})
				})
				return err == nil
			})
			vids = append(vids, cut+100)
		}

		Eventually(t, "every replica to agree on the outcome", func() bool {
			for _, n := range c.Nodes() {
				// An absent range record reads as the full range.
				r, err := n.Range(donor)
				if err != nil || (r.Lo == cut) == merged {
					return false
				}
			}
			return converged(t, c, 1) && (merged || converged(t, c, donor))
		})
		for _, n := range c.Nodes() {
			var missing []uint64
			if err := n.Read(holder, func(x *kv.Txn) error {
				for _, vid := range vids {
					ok, err := x.VertexExists(holder, vid)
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
				t.Fatalf("round %d: partition %d is missing %d of %d rows: %v",
					round, holder, len(missing), len(vids), missing)
			}
		}
		if !merged {
			// The next round splits the acceptor's own range again.
			cut /= 2
		}
	}
	t.Logf("outcomes: %d merged, %d aborted", outcomes[true], outcomes[false])
}

// GATE: a donor sealed for an acceptor that is then merged away and
// retired is not stranded. Its abort cannot be decided in a log that no
// longer exists, but each replica that applied the acceptor's whole log
// through the acceptor's own seal knows the donor's merge never happened.
func TestTheDonorOfARetiredAcceptorRecoversOnEveryReplica(t *testing.T) {
	c := Start(t, 3, 1, WithSealTimeout(1500*time.Millisecond), WithDonorRetention(200*time.Millisecond))
	const a, d = uint64(1 << 61), uint64(1 << 62)
	c.SplitPartition(t, 1, 2, a)
	c.WaitForLeader(t, 2)
	c.SplitPartition(t, 2, 3, d)
	c.WaitForLeader(t, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var vids []uint64
	for i := uint64(1); i <= 10; i++ {
		vid := d + i
		if err := c.Leader(3).Write(ctx, 3, func(x *kv.Txn) error {
			return x.CreateVertex(3, vid, []uint16{7})
		}); err != nil {
			t.Fatalf("seed %d: %v", vid, err)
		}
		vids = append(vids, vid)
	}
	if _, err := c.Leader(2).SealForTest(ctx, 2, 3); err != nil {
		t.Fatal(err)
	}
	if err := c.Leader(1).Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, "the recovered donor to take writes", func() bool {
		l := c.Leader(3)
		if l == nil {
			return false
		}
		wctx, wcancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer wcancel()
		return l.Write(wctx, 3, func(x *kv.Txn) error {
			return x.CreateVertex(3, d+100, []uint16{7})
		}) == nil
	})
	vids = append(vids, d+100)
	Eventually(t, "every replica of the donor to agree", func() bool { return converged(t, c, 3) })
	for _, n := range c.Nodes() {
		if err := n.Read(3, func(x *kv.Txn) error {
			for _, vid := range vids {
				ok, err := x.VertexExists(3, vid)
				if err != nil {
					return err
				}
				if !ok {
					t.Errorf("a replica of the donor is missing %d", vid)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

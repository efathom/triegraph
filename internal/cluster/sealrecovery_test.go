package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// Seal recovery: a merge that does not happen after its seal must leave
// the donor writable again, and the decision "it did not happen" is taken
// in the ACCEPTOR's log, where the merge itself would apply, so the two can
// never both take effect.

// writeDonor writes one vertex into the donor, returning the verdict.
func writeDonor(n *Node, pid uint32, vid uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return n.Write(ctx, pid, func(x *kv.Txn) error {
		return x.CreateVertex(pid, vid, []uint16{7})
	})
}

func proposeMerge(ctx context.Context, n *Node, into, from uint32, sealIndex uint64) error {
	return n.proposeFresh(ctx, into, func(ts uint64) ([]byte, error) {
		return encodeMerge(from, sealIndex, ts, nil)
	})
}

// A merge rejected at apply after its seal -- here because the acceptor
// was sealed in between -- aborts in the acceptor's log and unseals the
// donor before Merge returns. Nothing is lost and the donor takes writes.
func TestARejectedMergeUnsealsTheDonor(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70) // 1 = [0,50), 2 = [50,inf)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	n.afterSealHook = func() {
		// The acceptor becomes someone else's donor between Merge's checks
		// and its merge entry: the merge is rejected at apply.
		if _, err := n.seal(ctx, 1, 99); err != nil {
			t.Errorf("seal the acceptor: %v", err)
		}
	}
	if err := n.Merge(ctx, 1, 2); !errors.Is(err, ErrSealed) {
		t.Fatalf("Merge into an acceptor sealed after the donor = %v, want ErrSealed", err)
	}
	if _, sealed, err := n.sealIndex(2); err != nil || sealed {
		t.Fatalf("the donor is still sealed after the rejected merge (sealed=%v, err=%v)", sealed, err)
	}
	if has, err := n.hasRangeRecord(2); err != nil || !has {
		t.Fatalf("the donor lost its range record (has=%v, err=%v)", has, err)
	}
	if got := countVertices(t, n, 2); got != 2 {
		t.Errorf("the donor holds %d vertices, want its 2", got)
	}
	if err := writeDonor(n, 2, 80); err != nil {
		t.Errorf("the unsealed donor refused a write: %v", err)
	}
}

// An abort recorded in the acceptor's log first: the merge that follows it
// is rejected and moves nothing.
func TestAMergeAfterItsAbortIsRejected(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := n.seal(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.abortMerge(ctx, 1, 2, s); err != nil {
		t.Fatalf("abort before the merge = %v, want accepted", err)
	}
	// Idempotent: a second sweeper, or Merge's own recovery, aborting the
	// same merge again is accepted and changes nothing.
	if err := n.abortMerge(ctx, 1, 2, s); err != nil {
		t.Fatalf("a repeated abort = %v, want accepted", err)
	}
	if err := proposeMerge(ctx, n, 1, 2, s); !errors.Is(err, ErrMergeAborted) {
		t.Fatalf("merge after its abort = %v, want ErrMergeAborted", err)
	}
	if has, err := n.hasRangeRecord(2); err != nil || !has {
		t.Fatalf("the aborted merge removed the donor's range record (has=%v, err=%v)", has, err)
	}
	if got := countVertices(t, n, 1); got != 2 {
		t.Errorf("the acceptor holds %d vertices after an aborted merge, want its own 2", got)
	}
	if got := countVertices(t, n, 2); got != 2 {
		t.Errorf("the donor holds %d vertices after an aborted merge, want its 2", got)
	}
	r, err := n.Range(1)
	if err != nil {
		t.Fatal(err)
	}
	if r.Hi != 50 {
		t.Errorf("the acceptor's range = %+v after an aborted merge, want [0,50)", r)
	}
}

// The merge applied first: the abort that follows is rejected, so the
// donor is never unsealed and its retirement proceeds.
func TestAnAbortAfterTheMergeIsRejected(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := n.seal(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := proposeMerge(ctx, n, 1, 2, s); err != nil {
		t.Fatal(err)
	}
	if err := n.abortMerge(ctx, 1, 2, s); !errors.Is(err, ErrAlreadyMerged) {
		t.Fatalf("abort after the merge = %v, want ErrAlreadyMerged", err)
	}
	if err := n.recoverSeal(ctx, 1, 2, s); !errors.Is(err, ErrAlreadyMerged) {
		t.Fatalf("recovering a merged donor = %v, want ErrAlreadyMerged", err)
	}
	if _, sealed, err := n.sealIndex(2); err != nil || !sealed {
		t.Errorf("the merged-away donor was unsealed (sealed=%v, err=%v)", sealed, err)
	}
	if got := countVertices(t, n, 1); got != 4 {
		t.Errorf("the acceptor holds %d vertices, want all 4", got)
	}
}

// Unseal names the seal it undoes. Any other index -- an older seal, a
// newer one, or none -- is rejected and leaves the partition as it is.
func TestUnsealOnlyAtTheSameSealIndex(t *testing.T) {
	n := splitThen(t, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := n.seal(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []uint64{s - 1, s + 1} {
		if err := n.unseal(ctx, 2, wrong); !errors.Is(err, ErrNotSealedAt) {
			t.Errorf("unseal at %d of a seal at %d = %v, want ErrNotSealedAt", wrong, s, err)
		}
	}
	if _, sealed, err := n.sealIndex(2); err != nil || !sealed {
		t.Fatalf("a mismatched unseal cleared the seal (sealed=%v, err=%v)", sealed, err)
	}
	if err := n.unseal(ctx, 2, s); err != nil {
		t.Fatalf("unseal at the seal's own index = %v", err)
	}
	if _, sealed, err := n.sealIndex(2); err != nil || sealed {
		t.Fatalf("the partition is still sealed (sealed=%v, err=%v)", sealed, err)
	}
	if err := n.unseal(ctx, 2, s); !errors.Is(err, ErrNotSealedAt) {
		t.Errorf("unseal of an unsealed partition = %v, want ErrNotSealedAt", err)
	}
	if err := writeDonor(n, 2, 80); err != nil {
		t.Errorf("the unsealed partition refused a write: %v", err)
	}
}

// A seal whose merge is never proposed -- its proposer died -- is
// recovered by the donor leader's sweeper once SealTimeout has passed.
func TestTheSweeperRecoversAStrandedSeal(t *testing.T) {
	n := newNode(t, func(c *Config) { c.SealTimeout = 200 * time.Millisecond })
	seedVertices(t, n, 1, 10, 20, 60, 70)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })

	s, err := n.seal(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeDonor(n, 2, 80); !errors.Is(err, ErrSealed) {
		t.Fatalf("a write to the sealed donor = %v, want ErrSealed", err)
	}
	waitFor(t, "the sweeper to unseal the donor", func() bool {
		_, sealed, err := n.sealIndex(2)
		return err == nil && !sealed
	})
	if err := writeDonor(n, 2, 80); err != nil {
		t.Errorf("the recovered donor refused a write: %v", err)
	}
	if got := countVertices(t, n, 2); got != 3 {
		t.Errorf("the donor holds %d vertices, want 3", got)
	}
	// The abort is in the acceptor's log: the stranded merge, if it ever
	// arrives, is rejected.
	if err := proposeMerge(ctx, n, 1, 2, s); !errors.Is(err, ErrMergeAborted) {
		t.Errorf("the stranded merge arriving late = %v, want ErrMergeAborted", err)
	}
}

// A negative SealTimeout turns the sweeper off.
func TestANegativeSealTimeoutLeavesTheSealAlone(t *testing.T) {
	n := newNode(t, func(c *Config) { c.SealTimeout = -1 })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new partition to lead", func() bool { return n.LeaderID(2) != 0 })
	if _, err := n.seal(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if _, sealed, err := n.sealIndex(2); err != nil || !sealed {
		t.Errorf("the seal was cleared with the sweeper off (sealed=%v, err=%v)", sealed, err)
	}
}

// A donor sealed for one acceptor cannot be merged into another: the seal
// names the only log in which its abort can be decided.
func TestASealForOneAcceptorIsNotReusedForAnother(t *testing.T) {
	n := splitThen(t, 10, 60)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := n.seal(ctx, 2, 7); err != nil {
		t.Fatal(err)
	}
	if err := n.Merge(ctx, 1, 2); !errors.Is(err, ErrSealed) {
		t.Fatalf("Merge reusing a seal made for another acceptor = %v, want ErrSealed", err)
	}
	if _, err := n.seal(ctx, 2, 1); !errors.Is(err, ErrSealed) {
		t.Fatalf("re-sealing for another acceptor = %v, want ErrSealed", err)
	}
}

// Both new commands obey the stale-timestamp rule: refused, nothing
// recorded.
func TestAbortAndUnsealObeyTheStaleTimestampRule(t *testing.T) {
	n := openManagedNode(t)
	if err := writeAt(n, 1, 100, 1); err != nil {
		t.Fatal(err)
	}
	if err := n.applySeal(1, 2, &rpc.SealCommand{StoreTs: 150, Acceptor: 9}); err != nil {
		t.Fatal(err)
	}
	if err := n.applyMergeAbort(1, 3, &rpc.MergeAbortCommand{FromPid: 2, SealIndex: 7, StoreTs: 150}); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("stale abort = %v, want ErrStaleTimestamp", err)
	}
	if err := n.applyUnseal(1, 3, &rpc.UnsealCommand{SealIndex: 2, StoreTs: 120}); !errors.Is(err, ErrStaleTimestamp) {
		t.Errorf("stale unseal = %v, want ErrStaleTimestamp", err)
	}
	if keyPresent(t, n, kv.MergeOutcomeKey(1, 2, 7)) {
		t.Error("the stale abort recorded an outcome")
	}
	if _, sealed, err := n.sealIndex(1); err != nil || !sealed {
		t.Errorf("the stale unseal cleared the seal (sealed=%v, err=%v)", sealed, err)
	}
	if got := newestTS(t, n, 1); got != 150 {
		t.Errorf("L = %d, want 150", got)
	}
	if got, _ := n.readAppliedIndex(1); got != 2 {
		t.Errorf("applied index = %d, want 2", got)
	}
}

// threeWay gives a node C = [0,50), A = [50,100), D = [100,inf), with a
// short donor retention and the given seal timeout.
func threeWay(t *testing.T, sealTimeout time.Duration) *Node {
	t.Helper()
	n := newNode(t, func(c *Config) {
		c.SealTimeout = sealTimeout
		c.DonorRetention = 100 * time.Millisecond
	})
	seedVertices(t, n, 1, 10, 60, 110, 120)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 2 to lead", func() bool { return n.LeaderID(2) != 0 })
	if err := n.Split(ctx, 2, 3, 100); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 3 to lead", func() bool { return n.LeaderID(3) != 0 })
	return n
}

// D is sealed for a merge into A that never comes, and A is then merged
// into C and retired. A's log no longer exists to abort in, but this node
// applied all of it through A's own seal: the merge of D into A never
// happened and never can, so the sweeper unseals D directly.
func TestTheDonorOfARetiredAcceptorIsUnsealed(t *testing.T) {
	n := threeWay(t, 600*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := n.seal(ctx, 3, 2); err != nil {
		t.Fatal(err)
	}
	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the acceptor to retire", func() bool {
		r, err := n.isRetired(2)
		return err == nil && r
	})
	waitFor(t, "the sweeper to unseal the donor", func() bool {
		_, sealed, err := n.sealIndex(3)
		return err == nil && !sealed
	})
	if err := writeDonor(n, 3, 130); err != nil {
		t.Errorf("the recovered donor refused a write: %v", err)
	}
	if got := countVertices(t, n, 3); got != 3 {
		t.Errorf("the donor holds %d vertices, want 3", got)
	}
}

// A tombstone that does not attest the acceptor's log was applied through
// its seal here -- written before tombstones did, or for an acceptor this
// node never hosted -- proves nothing about the merge, so the donor stays
// sealed.
func TestAnUnattestedTombstoneLeavesTheDonorSealed(t *testing.T) {
	n := newNode(t, func(c *Config) { c.SealTimeout = 100 * time.Millisecond })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := n.Split(ctx, 1, 2, 50); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 2 to lead", func() bool { return n.LeaderID(2) != 0 })
	if err := n.data.SetAuto(kv.RetiredKey(9), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := n.seal(ctx, 2, 9); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if _, sealed, err := n.sealIndex(2); err != nil || !sealed {
		t.Errorf("a donor whose acceptor's log was never applied here was unsealed (sealed=%v, err=%v)", sealed, err)
	}
}

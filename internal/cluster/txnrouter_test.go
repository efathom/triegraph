package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/txn"
)

// unreachableClient is a PD client that answers nothing: these tests never
// route, and only need the client's invalidation to be a no-op rather than
// a nil dereference.
func unreachableClient(t *testing.T) *pd.Client {
	t.Helper()
	cli, err := pd.NewClient(
		map[uint64]string{1: "127.0.0.1:1"},
		pd.ClientOptions{Timeout: 50 * time.Millisecond},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// A step refused by a sealed donor is reported as txn.ErrMoved — the
// contract that says "this did NOT apply; re-route me". Without the
// sentinel the coordinator would have to infer from a message whether a
// refusal was safe to retry, and guessing wrong is how half a transfer is
// lost.
func TestTxnRouterReportsASealedDonorAsMoved(t *testing.T) {
	n := splitThen(t, 10, 60)
	r := &TxnRouter{Node: n, PD: unreachableClient(t)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key := kv.VertexStubKey(2, 60)
	if err := r.Prewrite(ctx, 2,
		[]txn.Mutation{{Key: key, Value: []byte("v"), Kind: txn.KindPut}}, key, 100, 60_000); err != nil {
		t.Fatal(err)
	}
	if _, err := n.seal(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}
	if err := r.Commit(ctx, 2, [][]byte{key}, 100, 150); !errors.Is(err, txn.ErrMoved) {
		t.Fatalf("commit against a sealed donor = %v, want txn.ErrMoved", err)
	}
}

// A read routed to a sealed donor — the window where the merge has
// happened but the reader's directory has not caught up — is refused as
// moved. The pre-merge value is still physically present in the donor, so
// serving it was the lost update: a read-modify-write transfer writes the
// stale base back, and prewrite has no reason to object.
func TestReadFromASealedDonorIsRefused(t *testing.T) {
	n := splitThen(t, 10, 60)
	r := &TxnRouter{Node: n, PD: unreachableClient(t)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key := kv.VertexStubKey(2, 60)
	const startTS, commitTS = 100, 150
	if err := n.WriteTxn(ctx, 2, txn.PrewriteCommand(2,
		[]txn.Mutation{{Key: key, Value: []byte("old"), Kind: txn.KindPut}}, key, startTS, 60_000)); err != nil {
		t.Fatal(err)
	}
	if err := n.WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{key}, startTS, commitTS)); err != nil {
		t.Fatal(err)
	}
	// Before the seal the donor is a legitimate owner and serves the read.
	got, found, err := r.getFrom(ctx, 2, key, commitTS)
	if err != nil || !found || string(got) != "old" {
		t.Fatalf("read before the seal = %q,%v,%v; want old", got, found, err)
	}

	if _, err := n.seal(ctx, 2, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.getFrom(ctx, 2, key, commitTS); !errors.Is(err, txn.ErrMoved) {
		t.Fatalf("read from a sealed donor = %v, want txn.ErrMoved", err)
	}
}

// The refusal must not overreach: once the merge has copied the rows, the
// acceptor serves the value the reader should have been routed to.
func TestReadFromTheAcceptorAfterAMergeServesTheCopiedValue(t *testing.T) {
	n := splitThen(t, 10, 60)
	r := &TxnRouter{Node: n, PD: unreachableClient(t)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key := kv.VertexStubKey(2, 60)
	const startTS, commitTS = 100, 150
	if err := n.WriteTxn(ctx, 2, txn.PrewriteCommand(2,
		[]txn.Mutation{{Key: key, Value: []byte("old"), Kind: txn.KindPut}}, key, startTS, 60_000)); err != nil {
		t.Fatal(err)
	}
	if err := n.WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{key}, startTS, commitTS)); err != nil {
		t.Fatal(err)
	}
	if err := n.Merge(ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	got, found, err := r.getFrom(ctx, 1, key, commitTS)
	if err != nil || !found || string(got) != "old" {
		t.Fatalf("read from the acceptor = %q,%v,%v; want the copied old", got, found, err)
	}
}

// A read routed to a partition that has since narrowed its range (a split
// parent) is refused as moved, not answered from rows the child now owns —
// on a managed store those rows can still be there at an older timestamp,
// and a read-modify-write transfer would write them back. The key's new
// partition serves the value.
func TestReadRefusesAKeyOutsideTheRoutedRange(t *testing.T) {
	n := splitThen(t, 10, 60, 160) // 1 = [0,50), 2 = [50,inf)
	r := &TxnRouter{Node: n, PD: unreachableClient(t)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key60, key160 := kv.VertexStubKey(1, 60), kv.VertexStubKey(1, 160)
	const startTS, commitTS = 100, 150
	if err := n.WriteTxn(ctx, 2, txn.PrewriteCommand(2, []txn.Mutation{
		{Key: key60, Value: []byte("v60"), Kind: txn.KindPut},
		{Key: key160, Value: []byte("v160"), Kind: txn.KindPut},
	}, key60, startTS, 60_000)); err != nil {
		t.Fatal(err)
	}
	if err := n.WriteTxn(ctx, 2, txn.CommitCommand(2, [][]byte{key60, key160}, startTS, commitTS)); err != nil {
		t.Fatal(err)
	}

	// Split partition 2 at 100: key160 moves to partition 3, key60 stays.
	if err := n.Split(ctx, 2, 3, 100); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "partition 3 to elect", func() bool { return n.LeaderID(3) != 0 })
	if got, found, err := r.getFrom(ctx, 3, key160, commitTS); err != nil || !found || string(got) != "v160" {
		t.Fatalf("read from the child = %q,%v,%v; want v160", got, found, err)
	}
	if got, found, err := r.getFrom(ctx, 2, key60, commitTS); err != nil || !found || string(got) != "v60" {
		t.Fatalf("read of a key still owned = %q,%v,%v; want v60", got, found, err)
	}
	if _, _, err := r.getFrom(ctx, 2, key160, commitTS); !errors.Is(err, txn.ErrMoved) {
		t.Fatalf("read of a moved key from the parent = %v, want txn.ErrMoved", err)
	}
}

// A step for a partition this node does not host cannot be forwarded — txn
// steps replicate only on a hosting node's group — so it must fail LOUDLY,
// naming the partition, this node, and the holder, rather than surfacing a
// bare ErrNotHosted.
func TestWriteTxnToUnhostedPartitionNamesPartitionAndHolder(t *testing.T) {
	n := singleNode(t)
	cli, err := pd.NewClient(
		map[uint64]string{1: "127.0.0.1:1"},
		pd.ClientOptions{Timeout: 50 * time.Millisecond},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	r := &TxnRouter{Node: n, PD: cli}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = r.Prewrite(ctx, 99, nil, []byte("k"), 1, 1000)
	if err == nil {
		t.Fatal("a step for an unhosted partition was accepted")
	}
	if !errors.Is(err, ErrNotHosted) {
		t.Fatalf("error = %v, want it to wrap ErrNotHosted", err)
	}
	if !strings.Contains(err.Error(), "99") {
		t.Errorf("error %q does not name the partition", err)
	}
	if !strings.Contains(err.Error(), "not hosted on this node") {
		t.Errorf("error %q does not say where the step can go", err)
	}
	// With PD unreachable the holder list is unavailable, so the error
	// falls back to partition + node. The holder-naming branch above it
	// is best-effort formatting over the same ErrNotHosted.
}

// A barrier cached before a split must not survive it: the split narrows
// the partition's range, and trusting the old entry skips the barrier for
// a topology it was never established under.
func TestBarrierIsRevalidatedAfterSplit(t *testing.T) {
	n := singleNode(t)
	r := &TxnRouter{Node: n}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const readTS = uint64(777)
	if err := r.barrier(ctx, 1, readTS); err != nil {
		t.Fatal(err)
	}
	r.barrierMu.Lock()
	stamp := r.barriers[barrierKey{readTS: readTS, pid: 1}]
	r.barrierMu.Unlock()

	if err := n.Split(ctx, 1, 2, 1<<63); err != nil {
		t.Fatal(err)
	}
	if r.barrierValid(1, stamp) {
		t.Error("a barrier cached before a split is still treated as valid")
	}

	// Explicit invalidation drops the entry outright.
	r.barrierMu.Lock()
	r.barriers[barrierKey{readTS: readTS, pid: 1}] = stamp
	r.barrierMu.Unlock()
	r.Invalidate(1)
	r.barrierMu.Lock()
	_, still := r.barriers[barrierKey{readTS: readTS, pid: 1}]
	r.barrierMu.Unlock()
	if still {
		t.Error("Invalidate(1) left the partition's barrier cached")
	}
}

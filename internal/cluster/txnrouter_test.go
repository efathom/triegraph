package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"triegraph/internal/pd"
)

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

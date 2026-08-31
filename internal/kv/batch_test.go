package kv

import (
	"bytes"
	"errors"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
)

// Simulate must produce the effects without committing them: the store is
// unchanged until ApplyOps runs.
func TestSimulateDoesNotCommit(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	ops, err := s.Simulate(func(x *Txn) error {
		return x.Set([]byte("k"), []byte("v"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || !bytes.Equal(ops[0].Key, []byte("k")) {
		t.Fatalf("ops = %+v, want one Set of k", ops)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		if _, err := x.Get([]byte("k")); err == nil {
			t.Error("Simulate committed the write")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		v, err := x.Get([]byte("k"))
		if err != nil || !bytes.Equal(v, []byte("v")) {
			t.Errorf("after ApplyOps: %q, %v; want v, nil", v, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The whole point: two stores that apply the same ops hold the same bytes,
// even though the closure that produced them ran only once.
func TestApplyOpsIsDeterministicAcrossStores(t *testing.T) {
	src, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()

	ops, err := src.Simulate(func(x *Txn) error {
		vid, err := x.NextVertexID(1)
		if err != nil {
			return err
		}
		if err := x.CreateVertex(1, vid, []uint16{7}); err != nil {
			return err
		}
		return x.SetEdgeLocal(1, vid, 3, vid+1, 0, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) == 0 {
		t.Fatal("a vertex-and-edge write recorded no ops")
	}

	replicas := make([]*Store, 2)
	for i := range replicas {
		r, err := Open(Options{InMemory: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		if err := r.ApplyOps(ops); err != nil {
			t.Fatal(err)
		}
		replicas[i] = r
	}
	a, b := dumpAll(t, replicas[0]), dumpAll(t, replicas[1])
	if len(a) != len(b) {
		t.Fatalf("replicas hold %d and %d keys", len(a), len(b))
	}
	for k, va := range a {
		if !bytes.Equal(va, b[k]) {
			t.Errorf("key %x differs between replicas", k)
		}
	}
}

// Deletes have to replicate too, or a delete on the leader is a no-op
// everywhere else.
func TestSimulateRecordsDeletes(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.Update(func(x *Txn) error { return x.Set([]byte("k"), []byte("v")) }); err != nil {
		t.Fatal(err)
	}
	ops, err := s.Simulate(func(x *Txn) error { return x.Delete([]byte("k")) })
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || !ops[0].Delete {
		t.Fatalf("ops = %+v, want one Delete", ops)
	}
	if err := s.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	if err := s.ViewAt(0, func(x *Txn) error {
		if _, err := x.Get([]byte("k")); err == nil {
			t.Error("the key survived a replicated delete")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func dumpAll(t *testing.T, s *Store) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	if err := s.ViewAt(0, func(x *Txn) error {
		return x.ScanPrefix(nil, func(k, v []byte) error {
			out[string(k)] = append([]byte(nil), v...)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// GATE: a write concurrent with DropPrefix must WAIT, not fail.
//
// Badger blocks writes store-wide while DropPrefix runs, and this store holds
// every partition on a node — so a merge dropping one partition's keyspace
// makes concurrent applies on unrelated partitions fail with
// badger.ErrBlockedWrites. It is transient by construction, and treating it
// as permanent has been expensive twice: first as a silently dropped entry
// acked to the proposer as a verdict (divergence), then as a Raft group
// stopped mid-run and never recovered.
func TestApplyOpsWaitsOutADropPrefix(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	// Enough rows under the dropped prefix that the drop takes real time.
	var seed []Op
	for i := 0; i < 20000; i++ {
		k := append(PartitionTagPrefix(9, TagVertexStub), byte(i>>8), byte(i))
		seed = append(seed, Op{Key: k, Val: []byte("x")})
	}
	if err := s.ApplyOps(seed); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- s.DropPrefix(PartitionPrefix(9)) }()

	// Writes to an UNRELATED partition, exactly as another partition's apply
	// loop would issue them while the merge runs.
	var wrote, blocked int
	deadline := time.Now().Add(20 * time.Second)
	for i := 0; i < 200 && time.Now().Before(deadline); i++ {
		k := append(PartitionTagPrefix(1, TagVertexStub), byte(i>>8), byte(i))
		err := s.ApplyOps([]Op{{Key: k, Val: []byte("y")}})
		if errors.Is(err, badger.ErrBlockedWrites) {
			blocked++
			continue
		}
		if err != nil {
			t.Fatalf("write %d during DropPrefix: %v", i, err)
		}
		wrote++
	}
	// Bounded on purpose. A DropPrefix that never returns used to hang here
	// until the package-wide 10-minute timeout killed every test in kv, with
	// the real cause buried in a goroutine dump. Badger stops the write
	// goroutine before DropPrefix takes the read timestamp it needs, so an
	// in-flight commit that the stopped writer was going to drain deadlocks
	// the store: the commit waits for a writer that is gone, DropPrefix waits
	// for that commit's watermark, and every later read and write waits too.
	// Failing fast here names it instead.
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DropPrefix: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("DropPrefix did not return within 60s — the store is deadlocked: " +
			"an in-flight commit is waiting for the write goroutine DropPrefix stopped, " +
			"and DropPrefix is waiting for that commit's read timestamp")
	}
	if blocked != 0 {
		t.Errorf("%d writes returned ErrBlockedWrites; they must wait instead", blocked)
	}
	if wrote == 0 {
		t.Fatal("no writes completed during the drop")
	}
	t.Logf("%d writes completed during DropPrefix, %d blocked", wrote, blocked)
}

// REGRESSION: DropPrefix must not begin while a write is in flight.
//
// Badger's DropPrefix stops the write goroutine before taking the read
// timestamp it needs. A commit already in flight is then stranded — its
// callback waits for the writer that was just stopped, so the transaction
// watermark never advances, so the drop waits forever, and since readTs gates
// every transaction the whole store hangs behind it. Production reaches this
// through cluster merge and snapshot install, which drop one partition's
// prefix while other partitions' apply loops are writing.
//
// The guard is what makes that impossible, so this pins the guard rather than
// the timing race, which is not reproducible on demand.
func TestDropPrefixWaitsForInFlightWrites(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.ApplyOps([]Op{{Key: append(PartitionTagPrefix(3, TagVertexStub), 1), Val: []byte("v")}}); err != nil {
		t.Fatal(err)
	}

	// Stand in for a write that has entered Badger's commit path.
	s.dropMu.RLock()

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- s.DropPrefix(PartitionPrefix(3))
	}()
	<-started

	select {
	case <-done:
		s.dropMu.RUnlock()
		t.Fatal("DropPrefix ran while a write was in flight; Badger will strand that " +
			"commit when it stops the write goroutine and the store will deadlock")
	case <-time.After(250 * time.Millisecond):
		// Correct: still waiting.
	}

	s.dropMu.RUnlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DropPrefix after the write finished: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("DropPrefix never completed after the in-flight write finished")
	}
}

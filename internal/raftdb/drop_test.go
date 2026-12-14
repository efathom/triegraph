package raftdb

import (
	"errors"

	badger "github.com/dgraph-io/badger/v4"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Badger blocks writes store-wide while DropPrefix runs, and this store
// holds every group's log on the node. Retiring one group (DropGroup) must
// not fail a write to another, which raftx treats as fatal: the chaos gate
// saw "partition 2 STOPPED ... persist applied index ...: Writes are
// blocked" on a node retiring merged-away partitions at startup. The
// writes wait the drop out and land.
func TestAWriteToOneGroupWaitsOutTheDropOfAnother(t *testing.T) {
	db := openTestDB(t)
	big, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	// A log big enough that the drop takes a while.
	val := make([]byte, 4<<10)
	for lo := uint64(1); lo <= 20000; lo += 500 {
		batch := make([]*raftpb.Entry, 0, 500)
		for i := lo; i < lo+500; i++ {
			batch = append(batch, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: val})
		}
		if err := big.Append(batch); err != nil {
			t.Fatal(err)
		}
	}
	other, err := db.Storage(2)
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var (
		wg     sync.WaitGroup
		writes atomic.Int64
		mu     sync.Mutex
		failed []error
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(1); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			err := other.Append([]*raftpb.Entry{{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: []byte("x")}})
			if err == nil {
				err = other.SetApplied(i)
			}
			if err != nil {
				mu.Lock()
				failed = append(failed, err)
				mu.Unlock()
				return
			}
			writes.Add(1)
		}
	}()
	// The writer is running before the drop starts, and still running
	// after it ends.
	waitWrites := func(n int64) {
		deadline := time.Now().Add(10 * time.Second)
		for writes.Load() < n && len(snapshotErrs(&mu, &failed)) == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
	waitWrites(10)
	start := time.Now()
	if err := db.DropGroup(1); err != nil {
		t.Fatal(err)
	}
	t.Logf("the drop took %v", time.Since(start))
	waitWrites(writes.Load() + 10)
	close(stop)
	wg.Wait()
	if len(failed) != 0 {
		t.Fatalf("a write to another group during the drop failed: %v", failed[0])
	}
}

func snapshotErrs(mu *sync.Mutex, errs *[]error) []error {
	mu.Lock()
	defer mu.Unlock()
	return append([]error(nil), *errs...)
}

// A drop that never ends must not stall the store's writes forever: the
// bound on waiting out a drop covers the wait for the drop guard too, and
// a write past it fails, as it did before writes waited at all.
func TestAWriteBehindAHungDropFailsAfterTheBound(t *testing.T) {
	db := openTestDB(t)
	s, err := db.Storage(1)
	if err != nil {
		t.Fatal(err)
	}
	old := maxBlockedWait
	maxBlockedWait = 100 * time.Millisecond
	t.Cleanup(func() { maxBlockedWait = old })
	db.drop.Lock() // a drop that hangs
	defer db.drop.Unlock()

	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- s.SetApplied(7) }()
	select {
	case err := <-done:
		if !errors.Is(err, badger.ErrBlockedWrites) {
			t.Fatalf("SetApplied behind a hung drop = %v, want a blocked-writes error", err)
		}
		if took := time.Since(start); took < maxBlockedWait {
			t.Fatalf("SetApplied gave up after %v, before the bound of %v", took, maxBlockedWait)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SetApplied behind a hung drop never returned")
	}
}

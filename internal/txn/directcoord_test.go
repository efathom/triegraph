package txn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// directCall is one step a fake direct router was asked to run.
type directCall struct {
	op       string // "prewrite", "commit", "rollback"
	pid      uint32
	keys     []string
	reads    []string
	counters []CounterDelta
	primary  bool   // commit/rollback: marked primary
	prim     string // prewrite: the primary it names
	commitTS uint64
}

// fakeDirectRouter records every step and answers from scripted failures.
// It keeps no state: the coordinator's decisions are what is under test.
type fakeDirectRouter struct {
	mu    sync.Mutex
	calls []directCall
	// prewriteErr rejects a partition's prewrite.
	prewriteErr map[uint32]error
	// commitErrs fails a partition's commits, one entry per attempt.
	commitErrs map[uint32][]error
	// commitAlways fails every commit of a partition, once commitErrs runs out.
	commitAlways map[uint32]error
}

func (f *fakeDirectRouter) DirectPrewrite(_ context.Context, pid uint32, muts []Mutation, reads [][]byte,
	counters []CounterDelta, primary []byte, startTS, ttl uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := directCall{op: "prewrite", pid: pid, prim: string(primary), counters: counters}
	for _, m := range muts {
		c.keys = append(c.keys, string(m.Key))
	}
	for _, r := range reads {
		c.reads = append(c.reads, string(r))
	}
	f.calls = append(f.calls, c)
	return f.prewriteErr[pid]
}

func (f *fakeDirectRouter) DirectCommit(_ context.Context, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, directCall{op: "commit", pid: pid, keys: strs(keys), primary: primary, commitTS: commitTS})
	if errs := f.commitErrs[pid]; len(errs) > 0 {
		f.commitErrs[pid] = errs[1:]
		return errs[0]
	}
	return f.commitAlways[pid]
}

func (f *fakeDirectRouter) DirectRollback(_ context.Context, pid uint32, keys [][]byte, primary bool, startTS uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, directCall{op: "rollback", pid: pid, keys: strs(keys), primary: primary})
	return nil
}

func (f *fakeDirectRouter) Status(context.Context, []byte, uint64) (Status, uint64, error) {
	return StatusPending, 0, nil
}

func (f *fakeDirectRouter) log() []directCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func strs(keys [][]byte) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	return out
}

func directCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func beginDirect(t *testing.T, r DirectRouter) *DirectTxn {
	t.Helper()
	c := NewDirectCoordinator(newFakeTSO(), r, 10_000)
	tx, err := c.Begin(directCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestPrewriteConflictRollsBackEveryPrewrittenPartition(t *testing.T) {
	for _, cause := range []error{ErrWriteConflict, &ErrLockedAt{Key: []byte("k")}} {
		t.Run(fmt.Sprint(cause), func(t *testing.T) {
			f := &fakeDirectRouter{prewriteErr: map[uint32]error{3: cause}}
			tx := beginDirect(t, f)
			tx.Put(1, []byte("a"), []byte("1"))
			tx.Put(2, []byte("b"), []byte("2"))
			tx.Put(3, []byte("c"), []byte("3"))

			_, err := tx.Commit(directCtx(t))
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("Commit = %v, want ErrConflict", err)
			}
			if !errors.Is(err, cause) {
				t.Errorf("Commit = %v, want it to keep the cause %v", err, cause)
			}
			rolled := map[uint32]bool{}
			for _, c := range f.log() {
				switch c.op {
				case "commit":
					t.Errorf("a rejected transaction committed partition %d", c.pid)
				case "rollback":
					rolled[c.pid] = true
					if c.pid == 1 && !c.primary {
						t.Errorf("the primary's partition was rolled back without marking it primary")
					}
				}
			}
			for _, pid := range []uint32{1, 2} {
				if !rolled[pid] {
					t.Errorf("partition %d was prewritten and never rolled back; calls %+v", pid, f.log())
				}
			}
		})
	}
}

func TestATooLargePrewriteIsNotAConflict(t *testing.T) {
	f := &fakeDirectRouter{prewriteErr: map[uint32]error{2: ErrTxnTooLarge}}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))

	_, err := tx.Commit(directCtx(t))
	if !errors.Is(err, ErrTxnTooLarge) || errors.Is(err, ErrConflict) {
		t.Fatalf("Commit = %v, want ErrTxnTooLarge and not ErrConflict", err)
	}
	var rolledPrimary bool
	for _, c := range f.log() {
		if c.op == "commit" {
			t.Errorf("a refused transaction committed partition %d", c.pid)
		}
		if c.op == "rollback" && c.pid == 1 {
			rolledPrimary = true
		}
	}
	if !rolledPrimary {
		t.Errorf("the prewritten primary partition was not rolled back; calls %+v", f.log())
	}
}

func TestThePrimaryCommitsBeforeAnySecondary(t *testing.T) {
	// The primary is the smallest key overall, here in partition 2, so
	// partition 2 is prewritten and committed first. Partition 1's first
	// commit fails transiently and is retried without failing the commit.
	f := &fakeDirectRouter{commitErrs: map[uint32][]error{1: {errors.New("transport blip")}}}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("m"), []byte("1"))
	tx.Delete(1, []byte("n"))
	tx.Put(2, []byte("a"), []byte("2"))
	tx.Put(3, []byte("z"), []byte("3"))
	tx.RecordRead(3, []byte("y"))
	tx.AddCounter(1, []byte("cnt"), 2)
	tx.AddCounter(1, []byte("cnt"), 3)

	commitTS, err := tx.Commit(directCtx(t))
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if commitTS <= tx.StartTS() {
		t.Fatalf("commitTS %d is not after start %d", commitTS, tx.StartTS())
	}
	calls := f.log()
	var order []string
	for _, c := range calls {
		order = append(order, fmt.Sprintf("%s %d", c.op, c.pid))
		if c.op == "prewrite" && c.prim != "a" {
			t.Errorf("partition %d prewrote naming primary %q, want %q", c.pid, c.prim, "a")
		}
		if c.op == "commit" {
			if c.commitTS != commitTS {
				t.Errorf("partition %d committed at %d, want %d", c.pid, c.commitTS, commitTS)
			}
			if c.primary != (c.pid == 2) {
				t.Errorf("partition %d committed with primary=%v", c.pid, c.primary)
			}
		}
		if c.op == "prewrite" && c.pid == 1 {
			if !slices.Equal(c.keys, []string{"m", "n"}) {
				t.Errorf("partition 1 prewrote keys %v, want [m n]", c.keys)
			}
			if len(c.counters) != 1 || string(c.counters[0].Key) != "cnt" || c.counters[0].Delta != 5 {
				t.Errorf("partition 1 prewrote counters %+v, want cnt+5", c.counters)
			}
		}
		if c.op == "prewrite" && c.pid == 3 && !slices.Equal(c.reads, []string{"y"}) {
			t.Errorf("partition 3 prewrote reads %v, want [y]", c.reads)
		}
	}
	want := []string{"prewrite 2", "prewrite 1", "prewrite 3", "commit 2"}
	if !slices.Equal(order[:4], want) {
		t.Fatalf("steps %v, want them to start %v", order, want)
	}
	commits := map[uint32]int{}
	for _, c := range calls[4:] {
		if c.op != "commit" {
			t.Errorf("unexpected %s on partition %d after the primary committed", c.op, c.pid)
		}
		commits[c.pid]++
	}
	if commits[1] != 2 || commits[3] != 1 {
		t.Errorf("secondary commits %v, want partition 1 twice (one retry) and 3 once", commits)
	}
}

func TestASecondaryWithNoLockAfterThePrimaryCommittedIsDone(t *testing.T) {
	f := &fakeDirectRouter{commitErrs: map[uint32][]error{2: {ErrNoLock}}}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	n := 0
	for _, c := range f.log() {
		if c.op == "commit" && c.pid == 2 {
			n++
		}
	}
	if n != 1 {
		t.Errorf("partition 2 committed %d times, want once: no lock means already resolved", n)
	}
}

func TestAReadOnlyTransactionTouchesNothing(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.RecordRead(1, []byte("a"))
	ts, err := tx.Commit(directCtx(t))
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if ts != tx.StartTS() {
		t.Errorf("read-only Commit = %d, want the start %d", ts, tx.StartTS())
	}
	if calls := f.log(); len(calls) != 0 {
		t.Errorf("a read-only transaction ran %+v", calls)
	}
}

func TestTheBufferReadsBackItsOwnWrites(t *testing.T) {
	tx := beginDirect(t, &fakeDirectRouter{})
	tx.Put(1, []byte("p/b"), []byte("2"))
	tx.Put(1, []byte("p/a"), []byte("1"))
	tx.Delete(1, []byte("p/c"))
	tx.Put(1, []byte("q/x"), []byte("9"))
	tx.Put(2, []byte("p/z"), []byte("0"))
	tx.Put(1, []byte("p/a"), []byte("1b"))

	if v, del, ok := tx.Get(1, []byte("p/a")); !ok || del || string(v) != "1b" {
		t.Errorf("Get p/a = %q deleted=%v buffered=%v, want the last put", v, del, ok)
	}
	if _, del, ok := tx.Get(1, []byte("p/c")); !ok || !del {
		t.Errorf("Get p/c: deleted=%v buffered=%v, want a buffered delete", del, ok)
	}
	if _, _, ok := tx.Get(2, []byte("p/a")); ok {
		t.Errorf("Get on another partition found partition 1's write")
	}
	ops := tx.Buffered(1, []byte("p/"))
	var got []string
	for _, op := range ops {
		got = append(got, fmt.Sprintf("%s=%s/%v", op.Key, op.Val, op.Delete))
	}
	want := []string{"p/a=1b/false", "p/b=2/false", "p/c=/true"}
	if !slices.Equal(got, want) {
		t.Errorf("Buffered = %v, want %v", got, want)
	}
}

func TestARejectedPrimaryCommitRollsBackEveryPartition(t *testing.T) {
	for _, cause := range []error{ErrNoLock, ErrMalformedCommand} {
		t.Run(fmt.Sprint(cause), func(t *testing.T) {
			f := &fakeDirectRouter{commitErrs: map[uint32][]error{1: {cause}}}
			tx := beginDirect(t, f)
			tx.Put(1, []byte("a"), []byte("1"))
			tx.Put(2, []byte("b"), []byte("2"))

			if _, err := tx.Commit(directCtx(t)); !errors.Is(err, cause) {
				t.Fatalf("Commit = %v, want %v", err, cause)
			}
			rolled := map[uint32]bool{}
			for _, c := range f.log() {
				if c.op == "commit" && c.pid != 1 {
					t.Errorf("secondary partition %d committed after the primary was refused", c.pid)
				}
				if c.op == "rollback" {
					rolled[c.pid] = true
				}
			}
			if !rolled[1] || !rolled[2] {
				t.Errorf("rolled back %v, want partitions 1 and 2; calls %+v", rolled, f.log())
			}
		})
	}
}

func TestGetReturnsACopyOfTheBufferedValue(t *testing.T) {
	tx := beginDirect(t, &fakeDirectRouter{})
	tx.Put(1, []byte("k"), []byte("abc"))
	v, _, _ := tx.Get(1, []byte("k"))
	v[0] = 'X'
	if v2, _, _ := tx.Get(1, []byte("k")); string(v2) != "abc" {
		t.Errorf("Get after mutating an earlier result = %q, want the buffer unchanged", v2)
	}
}

func TestAnUnreachableSecondaryDoesNotHangTheCommit(t *testing.T) {
	f := &fakeDirectRouter{commitAlways: map[uint32]error{2: errors.New("unreachable")}}
	c := NewDirectCoordinator(newFakeTSO(), f, 10_000)
	c.secondaryBound = 100 * time.Millisecond
	tx, err := c.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))

	done := make(chan error, 1)
	go func() {
		_, err := tx.Commit(context.Background()) // no deadline
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Commit = %v, want success: the primary decided it", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Commit still waiting on an unreachable secondary after 5s")
	}
}

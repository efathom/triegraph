package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"triegraph/internal/hlc"
	"triegraph/internal/kv"
)

// directCall is one step a fake direct router was asked to run.
type directCall struct {
	op       string // "prewrite", "commit", "rollback"
	pid      uint32
	keys     []string
	reads    []string
	counters []CounterDelta
	vertices []kv.VertexRead
	carried  []kv.Op
	primary  bool   // commit/rollback: marked primary
	prim     string // prewrite: the primary it names
	ttl      uint64 // prewrite: its locks' TTL, in milliseconds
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
	// route answers RouteKey; a key it does not list routes nowhere.
	route map[string]uint32
	// rollbackErr refuses a partition's rollbacks.
	rollbackErr map[uint32]error
}

func (f *fakeDirectRouter) RouteKey(_ context.Context, key []byte) (uint32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if pid, ok := f.route[string(key)]; ok {
		return pid, nil
	}
	return 0, errors.New("no route")
}

func (f *fakeDirectRouter) DirectPrewrite(_ context.Context, pid uint32, muts []Mutation, reads [][]byte,
	vertices []kv.VertexRead, counters []CounterDelta, carried []kv.Op, primary []byte, startTS, ttl uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := directCall{op: "prewrite", pid: pid, prim: string(primary), ttl: ttl, counters: counters, vertices: vertices, carried: carried}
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
	return f.rollbackErr[pid]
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

// Vertex reads travel with their partition's prewrite; a full read of a
// vertex covers a labels-only one, and a partition with only reads is
// prewritten so they are validated.
func TestVertexReadsTravelWithTheirPartitionsPrewrite(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.Delete(1, []byte("a"))
	tx.RecordVertex(1, 7, true)
	tx.RecordVertex(1, 7, false) // the full read wins, whatever the order
	tx.RecordVertex(1, 9, false)
	tx.RecordVertex(1, 9, true)
	tx.RecordVertex(1, 3, true)
	tx.RecordVertex(2, 5, false) // a partition with nothing written
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatal(err)
	}
	got := map[uint32][]kv.VertexRead{}
	for _, c := range f.calls {
		if c.op == "prewrite" {
			got[c.pid] = c.vertices
		}
	}
	want1 := []kv.VertexRead{{PID: 1, VID: 3, LabelsOnly: true}, {PID: 1, VID: 7}, {PID: 1, VID: 9}}
	if !slices.Equal(got[1], want1) {
		t.Errorf("partition 1 prewrite vertices = %v, want %v", got[1], want1)
	}
	if want2 := []kv.VertexRead{{PID: 2, VID: 5}}; !slices.Equal(got[2], want2) {
		t.Errorf("partition 2 prewrite vertices = %v, want %v", got[2], want2)
	}
}

// The overlay answers by full key, each key from its own partition's share.
func TestTheOverlayReadsEachPartitionsShare(t *testing.T) {
	tx := beginDirect(t, &fakeDirectRouter{})
	k1 := kv.VertexStubKey(1, 4)
	k2 := kv.VertexStubKey(2, 4)
	tx.Put(1, k1, []byte("one"))
	tx.Delete(2, k2)
	ov := tx.Overlay()
	if v, del, ok := ov.Get(k1); !ok || del || string(v) != "one" {
		t.Errorf("Get(partition 1 stub) = %q %v %v", v, del, ok)
	}
	if _, del, ok := ov.Get(k2); !ok || !del {
		t.Errorf("Get(partition 2 stub): deleted=%v buffered=%v, want a delete", del, ok)
	}
	if _, _, ok := ov.Get(kv.VertexStubKey(3, 4)); ok {
		t.Error("Get on an untouched partition found a write")
	}
	if ops := ov.Range(kv.PartitionPrefix(2)); len(ops) != 1 || !ops[0].Delete {
		t.Errorf("Range(partition 2) = %+v, want its one delete", ops)
	}
	if ops := ov.Range(nil); len(ops) != 2 || !bytes.Equal(ops[0].Key, k1) {
		t.Errorf("Range(everything) = %+v, want both writes in key order", ops)
	}
}

// A primary commit that is never answered before the context ends leaves
// the outcome unknown, and says so with its own sentinel: the transaction
// may have committed, so it is no plain failure.
func TestAnUnansweredPrimaryCommitIsInDoubt(t *testing.T) {
	f := &fakeDirectRouter{commitAlways: map[uint32]error{1: errors.New("unreachable")}}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := tx.Commit(ctx)
	if !errors.Is(err, ErrCommitInDoubt) {
		t.Fatalf("Commit = %v, want ErrCommitInDoubt", err)
	}
	if errors.Is(err, ErrConflict) {
		t.Errorf("an in-doubt commit reads as a conflict: %v", err)
	}
}

// Every recorded read is validated only once ALL of the transaction's write
// locks are in place: the last write prewrite carries its partition's
// reads, and every other partition's reads go in a validation step after
// it. Validated earlier, a read could pass before a crossing transaction
// locks the key, while that transaction's own read passes before this one
// locks its write -- and both would commit.
func TestReadsAreValidatedAfterEveryWriteIsLocked(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1")) // primary
	tx.RecordRead(1, []byte("r1"))
	tx.Put(2, []byte("b"), []byte("2"))
	tx.RecordRead(2, []byte("r2"))
	tx.RecordRead(3, []byte("r3")) // a partition read, never written
	tx.RecordVertex(1, 7, false)
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatal(err)
	}
	var steps []string
	for _, c := range f.log() {
		if c.op != "prewrite" {
			continue
		}
		steps = append(steps, fmt.Sprintf("%d keys=%v reads=%v vertices=%d", c.pid, c.keys, c.reads, len(c.vertices)))
	}
	want := []string{
		"1 keys=[a] reads=[] vertices=0",
		"2 keys=[b] reads=[r2] vertices=0", // the last write: every other lock is in place
		"1 keys=[] reads=[r1] vertices=1",
		"3 keys=[] reads=[r3] vertices=0",
	}
	if !slices.Equal(steps, want) {
		t.Errorf("prewrite steps\n %v\nwant\n %v", steps, want)
	}

	// A read that fails validation rolls back every written partition.
	f = &fakeDirectRouter{}
	tx = beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))
	tx.RecordRead(3, []byte("r3"))
	f.prewriteErr = map[uint32]error{3: ErrWriteConflict}
	if _, err := tx.Commit(directCtx(t)); !errors.Is(err, ErrConflict) {
		t.Fatalf("Commit = %v, want ErrConflict", err)
	}
	rolled := map[uint32]bool{}
	for _, c := range f.log() {
		if c.op == "commit" {
			t.Errorf("committed partition %d after a failed read", c.pid)
		}
		if c.op == "rollback" {
			rolled[c.pid] = true
		}
	}
	if !rolled[1] || !rolled[2] {
		t.Errorf("rolled back %v, want partitions 1 and 2", rolled)
	}
}

// A prewrite that fails for no verdict (a transport error) aborts the
// transaction retryably: everything was rolled back.
func TestAPrewriteThatFailsForNoVerdictAborts(t *testing.T) {
	f := &fakeDirectRouter{prewriteErr: map[uint32]error{2: errors.New("connection reset")}}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))
	_, err := tx.Commit(directCtx(t))
	if !errors.Is(err, ErrAborted) || errors.Is(err, ErrConflict) {
		t.Fatalf("Commit = %v, want ErrAborted", err)
	}
}

// SetCarried's rows go with each written partition's write prewrite, never
// with a read-only validation step.
func TestCarriedRowsRideOnEachWrittenPartition(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))
	tx.RecordRead(3, []byte("r"))
	tx.SetCarried(func(pid uint32) []kv.Op {
		return []kv.Op{{Key: []byte(fmt.Sprintf("name@%d", pid)), Val: []byte("n")}}
	})
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatal(err)
	}
	for _, c := range f.log() {
		if c.op != "prewrite" {
			continue
		}
		want := 0
		if len(c.keys) > 0 {
			want = 1
		}
		if len(c.carried) != want || (want == 1 && string(c.carried[0].Key) != fmt.Sprintf("name@%d", c.pid)) {
			t.Errorf("partition %d prewrite (keys %v) carried %+v", c.pid, c.keys, c.carried)
		}
	}
}

// The carry hook may read the transaction's own buffer.
func TestTheCarryHookMayReadTheBuffer(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.SetCarried(func(pid uint32) []kv.Op { return tx.Buffered(pid, nil) })
	done := make(chan error, 1)
	go func() { _, err := tx.Commit(directCtx(t)); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Commit deadlocked on a hook that reads the buffer")
	}
}

// A primary commit whose reply was lost, retried after its partition
// split: the old owner refuses it as moved, and the decision is asked of
// the primary's new owner. The old owner's refusal is not a rollback.
func TestAPrimaryCommitFollowsItsPrimaryAcrossASplit(t *testing.T) {
	f := &fakeDirectRouter{
		commitErrs: map[uint32][]error{1: {errors.New("reply lost"), fmt.Errorf("%w: split", ErrMoved)}},
		route:      map[string]uint32{"a": 3},
	}
	f.commitAlways = map[uint32]error{1: fmt.Errorf("%w: split", ErrMoved)}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(1, []byte("b"), []byte("2"))
	tx.Put(2, []byte("c"), []byte("3"))
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatalf("Commit = %v, want it committed at the new owner", err)
	}
	var at3 *directCall
	for _, c := range f.log() {
		if c.op == "rollback" {
			t.Errorf("a committed transaction was rolled back on partition %d", c.pid)
		}
		if c.op == "commit" && c.pid == 3 {
			at3 = &c
		}
	}
	if at3 == nil || !at3.primary || !slices.Equal(at3.keys, []string{"a"}) {
		t.Errorf("the new owner was asked %+v, want the primary key alone; calls %+v", at3, f.log())
	}
}

// Part of the primary's share moved and the primary did not: its own
// partition still answers for it, about it alone.
func TestAPrimaryThatStayedAnswersForAShareThatMoved(t *testing.T) {
	f := &fakeDirectRouter{
		commitErrs: map[uint32][]error{1: {errors.New("reply lost"), fmt.Errorf("%w: split", ErrMoved)}},
		route:      map[string]uint32{"a": 1},
	}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(1, []byte("b"), []byte("2"))
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatalf("Commit = %v", err)
	}
	calls := f.log()
	last := calls[len(calls)-1]
	if last.op != "commit" || !slices.Equal(last.keys, []string{"a"}) {
		t.Errorf("the last call is %+v, want a commit of the primary key alone", last)
	}
}

// A rollback the primary refuses as committed must leave the secondaries.
func TestARollbackTheCommittedPrimaryRefusesStops(t *testing.T) {
	f := &fakeDirectRouter{
		commitAlways: map[uint32]error{1: fmt.Errorf("%w: x", ErrMalformedCommand)},
		rollbackErr:  map[uint32]error{1: ErrAlreadyRolledBack},
	}
	tx := beginDirect(t, f)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.Put(2, []byte("b"), []byte("2"))
	if _, err := tx.Commit(directCtx(t)); err == nil {
		t.Fatal("Commit succeeded, want the verdict")
	}
	for _, c := range f.log() {
		if c.op == "rollback" && c.pid == 2 {
			t.Errorf("the secondary was rolled back though the primary's rollback was refused")
		}
	}
}

// A lock's TTL counts from the transaction's start, so one staged by a
// transaction a minute old has to be given that minute on top: otherwise it
// is born expired, and the first reader rolls the commit back.
func TestALongTransactionsLocksAreNotBornExpired(t *testing.T) {
	f := &fakeDirectRouter{}
	tx := beginDirect(t, f)
	tx.startTS = hlc.Encode(time.Now().Add(-time.Minute).UnixMilli(), 0)
	tx.Put(1, []byte("a"), []byte("1"))
	tx.RecordRead(2, []byte("b")) // a validation prewrite of its own
	if _, err := tx.Commit(directCtx(t)); err != nil {
		t.Fatal(err)
	}
	prewrites := 0
	for _, c := range f.log() {
		if c.op != "prewrite" {
			continue
		}
		prewrites++
		l := Lock{StartTS: tx.startTS, TTLMillis: c.ttl}
		if left := l.remaining(uint64(time.Now().UnixMilli())); left < 9*time.Second || left > 11*time.Second {
			t.Errorf("partition %d's locks expire in %v, want about the configured 10s", c.pid, left)
		}
	}
	if prewrites != 2 {
		t.Errorf("%d prewrites, want 2", prewrites)
	}
}

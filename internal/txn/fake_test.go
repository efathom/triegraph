package txn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
)

var errFakeCrash = errors.New("txn: simulated coordinator crash")

// errFakeClosed is returned once a test has ended and its store is about to
// close. The coordinator's secondary commits are asynchronous, so one can
// still be running (or sleeping in a re-route backoff) when the test's
// cleanup runs; touching the closed store is a data race with Close and a
// "DB Closed" panic, not a coordinator bug.
var errFakeClosed = errors.New("txn: fake router closed")

// fakeRouter is a single-process Router over one kv.Store, with a
// configurable key -> partition mapping.
//
// Not a shortcut around testing the real thing — the exit gate runs on a
// real cluster. It is here so the coordinator's decisions can be tested
// without a network in the way.
type fakeRouter struct {
	mu    sync.Mutex
	s     *kv.Store
	route func(key []byte) uint32

	// moved makes every step against a partition fail with ErrMoved, as a
	// sealed merge donor does: the old pid refuses and the route function
	// already points at the new owner. onRefuse is the test's cue to move
	// the route, the way a directory refresh would.
	moved    map[uint32]bool
	onRefuse func(pid uint32)

	// failCommitAfter aborts the coordinator partway through phase 2, which
	// is how the crash-recovery tests produce an in-doubt transaction.
	failCommitAfter int
	commits         int

	// events records applied prewrites in order, for tests that assert the
	// primary is staged before its secondaries. Refusals are not recorded:
	// they did not apply.
	events []string

	// closed is set by the test's cleanup, under mu so it waits for any
	// in-flight step to finish before the store closes underneath it.
	closed bool
}

// movedNow reports whether pid refuses a step, and runs the test's refusal
// hook. The hook is called with f.mu NOT held: it moves the route, and a
// hook that took the lock the refusing step holds would deadlock.
func (f *fakeRouter) movedNow(pid uint32) bool {
	f.mu.Lock()
	moved, hook := f.moved[pid], f.onRefuse
	f.mu.Unlock()
	if !moved {
		return false
	}
	if hook != nil {
		hook(pid)
	}
	return true
}

func newFakeRouter(t *testing.T, route func([]byte) uint32) *fakeRouter {
	t.Helper()
	f := &fakeRouter{s: testStore(t), route: route}
	// Registered after testStore's Close, so LIFO runs this first: taking
	// mu waits for any in-flight step, and every step checks closed under
	// the same lock before touching the store. A secondary-commit goroutine
	// that outlives its test then gets errFakeClosed instead of panicking
	// on a closed DB.
	t.Cleanup(func() {
		f.mu.Lock()
		f.closed = true
		f.mu.Unlock()
	})
	return f
}

func (f *fakeRouter) RouteKey(_ context.Context, key []byte) (uint32, error) {
	return f.route(key), nil
}

func (f *fakeRouter) Prewrite(_ context.Context, pid uint32, muts []Mutation,
	primary []byte, startTS, ttl uint64) error {
	if f.movedNow(pid) {
		return ErrMoved
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFakeClosed
	}
	for _, m := range muts {
		f.events = append(f.events, fmt.Sprintf("prewrite %s@%d", m.Key, pid))
	}
	return f.s.Update(func(x *kv.Txn) error {
		return Prewrite(x, pid, muts, primary, startTS, ttl)
	})
}

func (f *fakeRouter) Commit(_ context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	if f.movedNow(pid) {
		return ErrMoved
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFakeClosed
	}
	if f.failCommitAfter > 0 && f.commits >= f.failCommitAfter {
		return errFakeCrash
	}
	f.commits++
	return f.s.Update(func(x *kv.Txn) error {
		return CommitKeys(x, pid, keys, startTS, commitTS)
	})
}

func (f *fakeRouter) Rollback(_ context.Context, pid uint32, keys [][]byte, startTS uint64) error {
	if f.movedNow(pid) {
		return ErrMoved
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFakeClosed
	}
	return f.s.Update(func(x *kv.Txn) error {
		return RollbackKeys(x, pid, keys, startTS)
	})
}

func (f *fakeRouter) Resolve(_ context.Context, key []byte, l Lock, nowMillis uint64) (Status, error) {
	primaryPID := f.route(l.Primary)
	if f.movedNow(primaryPID) {
		return StatusPending, ErrMoved
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return StatusPending, errFakeClosed
	}
	var (
		st       Status
		commitTS uint64
	)
	if err := f.s.Update(func(x *kv.Txn) error {
		var err error
		st, commitTS, err = CheckPrimary(x, primaryPID, l.Primary, l.StartTS, nowMillis)
		return err
	}); err != nil {
		return StatusPending, err
	}
	if st == StatusPending {
		return st, nil
	}
	pid := f.route(key)
	return st, f.s.Update(func(x *kv.Txn) error {
		return ResolveOnPartition(x, pid, key, l.StartTS, st, commitTS)
	})
}

func (f *fakeRouter) Get(_ context.Context, key []byte, readTS uint64) ([]byte, bool, error) {
	pid := f.route(key)
	if f.movedNow(pid) {
		return nil, false, ErrMoved
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, false, errFakeClosed
	}
	var (
		val   []byte
		found bool
		gerr  error
	)
	if err := f.s.ViewAt(0, func(x *kv.Txn) error {
		val, found, gerr = Get(x, pid, key, readTS)
		return nil
	}); err != nil {
		return nil, false, err
	}
	return val, found, gerr
}

// record reads a key's newest decision out of a partition, for tests that
// assert where a re-routed step landed.
func (f *fakeRouter) record(pid uint32, key []byte) (WriteRecord, uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return WriteRecord{}, 0, false, errFakeClosed
	}
	var (
		rec   WriteRecord
		ts    uint64
		found bool
		lerr  error
	)
	verr := f.s.ViewAt(0, func(x *kv.Txn) error {
		rec, ts, found, lerr = LatestWrite(x, pid, key, ^uint64(0))
		return lerr
	})
	if verr != nil {
		return WriteRecord{}, 0, false, verr
	}
	return rec, ts, found, lerr
}

// lock reads a key's lock out of a partition, for tests that assert an old
// owner was left clean.
func (f *fakeRouter) lock(pid uint32, key []byte) (Lock, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return Lock{}, false, errFakeClosed
	}
	var (
		l    Lock
		ok   bool
		lerr error
	)
	verr := f.s.ViewAt(0, func(x *kv.Txn) error {
		l, ok, lerr = ReadLock(x, pid, key)
		return lerr
	})
	if verr != nil {
		return Lock{}, false, verr
	}
	return l, ok, lerr
}

// applied returns the prewrite order, oldest first.
func (f *fakeRouter) applied() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func (f *fakeRouter) commitCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.commits
}

// waitForQuiet blocks until the commit count stops moving, so a test can
// observe the state after the coordinator's fire-and-forget secondary
// commits have settled. A single idle instant is not enough — a goroutine
// can be between scheduling and Commit — so it requires two consecutive
// stable readings a beat apart.
func (f *fakeRouter) waitForQuiet(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	last := -1
	for time.Now().Before(deadline) {
		n := f.commitCount()
		if n == last && n >= 0 {
			return
		}
		last = n
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("commits never settled; a secondary-commit goroutine is still running")
}

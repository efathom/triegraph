package txn

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"triegraph/internal/kv"
)

var errFakeCrash = errors.New("txn: simulated coordinator crash")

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

	// failCommitAfter aborts the coordinator partway through phase 2, which
	// is how the crash-recovery tests produce an in-doubt transaction.
	failCommitAfter int
	commits         int
}

func newFakeRouter(t *testing.T, route func([]byte) uint32) *fakeRouter {
	t.Helper()
	return &fakeRouter{s: testStore(t), route: route}
}

func (f *fakeRouter) RouteKey(_ context.Context, key []byte) (uint32, error) {
	return f.route(key), nil
}

func (f *fakeRouter) Prewrite(_ context.Context, pid uint32, muts []Mutation,
	primary []byte, startTS, ttl uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.s.Update(func(x *kv.Txn) error {
		return Prewrite(x, pid, muts, primary, startTS, ttl)
	})
}

func (f *fakeRouter) Commit(_ context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCommitAfter > 0 && f.commits >= f.failCommitAfter {
		return errFakeCrash
	}
	f.commits++
	return f.s.Update(func(x *kv.Txn) error {
		return CommitKeys(x, pid, keys, startTS, commitTS)
	})
}

func (f *fakeRouter) Rollback(_ context.Context, pid uint32, keys [][]byte, startTS uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.s.Update(func(x *kv.Txn) error {
		return RollbackKeys(x, pid, keys, startTS)
	})
}

func (f *fakeRouter) Resolve(_ context.Context, key []byte, l Lock, nowMillis uint64) (Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	primaryPID := f.route(l.Primary)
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
	f.mu.Lock()
	defer f.mu.Unlock()
	var (
		val   []byte
		found bool
		gerr  error
	)
	pid := f.route(key)
	if err := f.s.ViewAt(0, func(x *kv.Txn) error {
		val, found, gerr = Get(x, pid, key, readTS)
		return nil
	}); err != nil {
		return nil, false, err
	}
	return val, found, gerr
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

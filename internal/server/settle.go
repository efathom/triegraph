package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"triegraph/internal/rpc"
)

// settler is one query's read gate for the partitions this node serves.
//
// A query reads every partition at one timestamp, readTS, and that read is
// final only once the partition has settled there: everything stamped at
// or below readTS applied, and no transaction that could still commit at
// or below it holding a lock (see cluster.Node.Settle). Without it a
// direct transaction whose commit is in flight below readTS is half-seen
// -- its rows on one partition, not yet on another.
//
// Each partition is settled once per query, on first touch: once settled
// at readTS it stays settled, so a second call would only cost a lookup,
// but concurrent first touches (the batched expander and the label scan
// fan out) would each start a Settle of their own. They share one instead,
// and its outcome, failure included, is every caller's: a query whose
// partition could not be settled must not read it on a retry that happens
// to race the lock's release.
//
// Partitions served elsewhere are settled by the node serving them, at
// the timestamp the request carries: this node does not host them and
// cannot settle them.
type settler struct {
	readTS uint64
	settle func(ctx context.Context, pid uint32, ts uint64) error
	// budget bounds one partition's settle; rpc.ReadGateTimeout unless a
	// test shortens it.
	budget time.Duration

	mu    sync.Mutex
	calls map[uint32]*settleCall
}

// settleCall is one partition's settle, shared by every caller.
type settleCall struct {
	done chan struct{}
	err  error
	// waiters counts the callers that found it in flight and waited on
	// it, rather than starting their own. Guarded by settler.mu.
	waiters int
}

func newSettler(readTS uint64, settle func(ctx context.Context, pid uint32, ts uint64) error) *settler {
	return &settler{readTS: readTS, settle: settle, budget: rpc.ReadGateTimeout,
		calls: map[uint32]*settleCall{}}
}

// once settles pid at the query's read timestamp, the first time any
// caller asks; every other caller waits for that one's outcome, or for its
// own ctx. A read at latest (readTS 0, an unmanaged store) settles nothing.
func (s *settler) once(ctx context.Context, pid uint32) error {
	if s == nil || s.readTS == 0 {
		return nil
	}
	s.mu.Lock()
	c, ok := s.calls[pid]
	if !ok {
		c = &settleCall{done: make(chan struct{})}
		s.calls[pid] = c
	} else {
		c.waiters++
	}
	s.mu.Unlock()
	if !ok {
		// Deferred, so a panicking settle still releases its waiters.
		defer close(c.done)
		c.err = s.run(ctx, pid)
		if c.err != nil && ctx.Err() != nil {
			// Cut off by this caller's own context: that is no outcome of
			// the partition's, so the next read settles again.
			s.mu.Lock()
			if s.calls[pid] == c {
				delete(s.calls, pid)
			}
			s.mu.Unlock()
		}
		return c.err
	}
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run is one settle, bounded by the read gate's budget.
//
// The budget is the query's protection against a partition that cannot
// resolve the lock holding it back: a Bolt session's context has no
// deadline, and Settle waits as long as its context lets it. A live lock
// holds it for up to the transaction's TTL, which the budget allows for.
// Running out of it is rpc.ErrReadGateTimeout, which says what happened
// and that a retry may succeed; the caller's own cancellation stays the
// caller's.
func (s *settler) run(ctx context.Context, pid uint32) error {
	gctx, cancel := context.WithTimeout(ctx, s.budget)
	defer cancel()
	err := s.settle(gctx, pid, s.readTS)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return fmt.Errorf("server: partition %d at %d: %w: %w", pid, s.readTS, rpc.ErrReadGateTimeout, err)
	default:
		return fmt.Errorf("server: settle partition %d at %d: %w", pid, s.readTS, err)
	}
}

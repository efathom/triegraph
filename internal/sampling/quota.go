package sampling

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// ErrQuotaExceeded means one request asks for more draws than the node's
// whole budget: it can never be admitted, and waiting would only hide that.
var ErrQuotaExceeded = errors.New("sampling: request exceeds the node's draw quota")

// Quota bounds the sampling draws in flight on one node (spec §10.2, R8:
// stampede control). A request that does not fit waits its turn, until its
// context ends; admitted work keeps its latency, queued work keeps its
// place. A single semaphore with a condition variable, because the cost is
// known up front (seeds × Π fan-out) and nothing here needs fairness
// beyond FIFO wake-ups.
type Quota struct {
	max int64

	mu     sync.Mutex
	cond   *sync.Cond
	used   int64
	queued int
}

func NewQuota(maxDraws int64) *Quota {
	q := &Quota{max: maxDraws}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Acquire blocks until cost draws are available or ctx ends, and returns
// the release. The context is watched by AfterFunc, which broadcasts on
// expiry so a waiter parked on the condition variable sees it.
func (q *Quota) Acquire(ctx context.Context, cost int64) (func(), error) {
	if cost > q.max {
		return nil, fmt.Errorf("%w: %d draws, quota %d", ErrQuotaExceeded, cost, q.max)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.used+cost > q.max {
		q.queued++
		stop := context.AfterFunc(ctx, func() {
			q.mu.Lock()
			q.cond.Broadcast()
			q.mu.Unlock()
		})
		for q.used+cost > q.max && ctx.Err() == nil {
			q.cond.Wait()
		}
		stop()
		q.queued--
		if ctx.Err() != nil {
			return nil, fmt.Errorf("sampling: waited for quota (%d draws, %d queued): %w",
				cost, q.queued, ctx.Err())
		}
	}
	q.used += cost
	var once sync.Once
	return func() {
		once.Do(func() {
			q.mu.Lock()
			q.used -= cost
			q.cond.Broadcast()
			q.mu.Unlock()
		})
	}, nil
}

// Queued reports how many requests are waiting.
func (q *Quota) Queued() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.queued
}

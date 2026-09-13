package txn

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// TSO hands out globally ordered timestamps. In production this is
// pd.Client; every timestamp in the system comes from there.
type TSO interface {
	Timestamp(ctx context.Context) (uint64, error)
}

// Coordinator begins transactions. It holds NO durable state: any
// coordinator can resolve any transaction from what is in the store
// (spec §7.3), which is why a crashed one costs nothing but the locks it
// left behind.
type Coordinator struct {
	tso       TSO
	router    Router
	ttlMillis uint64
	// now is the resolver's wall clock. It is used ONLY for lock-expiry
	// decisions, never to order anything.
	now func() uint64
	// secondaryCommitFailures counts async secondary roll-forwards that
	// returned an error. A failure here is a delay, not a loss — a later
	// reader resolves the leftover lock from the committed primary — but
	// an ever-growing count means resolvers are doing the coordinator's
	// work on the read path, which is a latency problem worth graphing.
	secondaryCommitFailures atomic.Uint64
}

func NewCoordinator(tso TSO, r Router, ttlMillis uint64) *Coordinator {
	if ttlMillis == 0 {
		ttlMillis = 10_000
	}
	return &Coordinator{
		tso: tso, router: r, ttlMillis: ttlMillis,
		now: func() uint64 { return uint64(time.Now().UnixMilli()) },
	}
}

// Txn accumulates mutations against a fixed snapshot.
type Txn struct {
	c       *Coordinator
	startTS uint64

	mu   sync.Mutex
	muts map[string]Mutation // by key, so a repeated Set overwrites
	done bool
}

func (c *Coordinator) Begin(ctx context.Context) (*Txn, error) {
	ts, err := c.tso.Timestamp(ctx)
	if err != nil {
		return nil, fmt.Errorf("txn: begin: %w", err)
	}
	return &Txn{c: c, startTS: ts, muts: map[string]Mutation{}}, nil
}

// SecondaryCommitFailures counts async secondary roll-forwards that failed.
// See the field comment for why a nonzero count is latency, not loss.
func (c *Coordinator) SecondaryCommitFailures() uint64 {
	return c.secondaryCommitFailures.Load()
}

func (t *Txn) StartTS() uint64 { return t.startTS }

func (t *Txn) Set(key, val []byte) {
	t.stage(Mutation{Key: append([]byte(nil), key...), Value: append([]byte(nil), val...), Kind: KindPut})
}

func (t *Txn) Delete(key []byte) {
	t.stage(Mutation{Key: append([]byte(nil), key...), Kind: KindDelete})
}

func (t *Txn) stage(m Mutation) {
	t.mu.Lock()
	// Keyed by key, so a second Set on the same key replaces the first
	// rather than staging two versions at one start_ts.
	t.muts[string(m.Key)] = m
	t.mu.Unlock()
}

// Get reads at this transaction's snapshot, seeing its own staged writes.
//
// Reading through to the store for a key we have already written would
// return the pre-transaction value, and every read-modify-write caller would
// have to keep a shadow copy to compensate.
func (t *Txn) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	t.mu.Lock()
	m, staged := t.muts[string(key)]
	t.mu.Unlock()
	if staged {
		if m.Kind == KindDelete {
			return nil, false, nil
		}
		return m.Value, true, nil
	}
	return t.c.getResolving(ctx, key, t.startTS)
}

// getResolving reads a key, resolving any lock that stands in the way.
//
// A lock is not an error to the caller: it means some other transaction is
// in doubt, and the answer is knowable from its primary. Only a lock whose
// transaction is still live and unexpired makes us wait -- and then we wait
// for as long as the caller's context allows, because the wait is bounded
// by something real: the lock's TTL. A holder that never decides is
// rolled back by the first Resolve after its TTL, so a reader that keeps
// asking gets an answer within TTL of the holder's start. This used to
// give up after eight attempts, about 360 ms of backoff against a 10 s
// TTL, and reported the key "still locked" -- true, and the caller's
// problem to retry, which the chaos worker did by hand. An aborted 2PC
// leaves its primary lock behind on purpose (Percolator cleans up
// lazily), so meeting one is the ordinary case after contention, not a
// fault.
func (c *Coordinator) getResolving(ctx context.Context, key []byte, readTS uint64) ([]byte, bool, error) {
	backoff := 10 * time.Millisecond
	for {
		val, found, err := c.router.Get(ctx, key, readTS)
		if err == nil {
			return val, found, nil
		}
		l, lockedKey, ok := IsLocked(err)
		if !ok {
			return nil, false, err
		}
		st, rerr := c.router.Resolve(ctx, lockedKey, l, c.now())
		if rerr != nil {
			return nil, false, rerr
		}
		if st != StatusPending {
			continue // decided; the next Get sees the record, not the lock
		}
		// The holder is alive and within its TTL. Back off; killing it
		// would abort a transaction for being slow. Never past the moment
		// its TTL runs out, though: that is when Resolve can decide it.
		wait := backoff
		if l.TTLMillis != 0 {
			if left := l.remaining(c.now()); left < wait {
				wait = left
			}
		}
		select {
		case <-ctx.Done():
			return nil, false, fmt.Errorf("txn: key %x locked by txn %d for the whole wait: %w",
				key, l.StartTS, ctx.Err())
		case <-time.After(wait):
		}
		if backoff < 250*time.Millisecond {
			backoff *= 2
		}
	}
}

// Commit makes the transaction's writes visible.
func (t *Txn) Commit(ctx context.Context) (uint64, error) {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return 0, errors.New("txn: already finished")
	}
	t.done = true
	muts := make([]Mutation, 0, len(t.muts))
	for _, m := range t.muts {
		muts = append(muts, m)
	}
	t.mu.Unlock()

	if len(muts) == 0 {
		return t.startTS, nil
	}
	// Deterministic order, so two coordinators racing on the same keys
	// prewrite them in the same sequence and one loses cleanly rather than
	// both deadlocking on each other's first key.
	sort.Slice(muts, func(i, j int) bool { return string(muts[i].Key) < string(muts[j].Key) })

	byPID := map[uint32][]Mutation{}
	for _, m := range muts {
		pid, err := t.c.router.RouteKey(ctx, m.Key)
		if err != nil {
			return 0, err
		}
		byPID[pid] = append(byPID[pid], m)
	}
	pids := make([]uint32, 0, len(byPID))
	for pid := range byPID {
		pids = append(pids, pid)
	}
	sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })

	if len(pids) == 1 {
		return t.commit1PC(ctx, pids[0], byPID[pids[0]])
	}
	return t.commit2PC(ctx, pids, byPID)
}

// prewriteResolving stages a partition's mutations, resolving any lock that
// blocks it and retrying.
//
// Without this, two transactions touching the same keys back to back
// deadlock: the first one's secondary commit is asynchronous, so the second
// one's prewrite meets a live lock — and the lock will not clear until that
// commit lands, which it cannot, because the prewrite has by then taken the
// key. Percolator's paper leaves resolution to readers; every production
// implementation resolves on the write path too, for exactly this reason.
func (c *Coordinator) prewriteResolving(ctx context.Context, pid uint32, muts []Mutation,
	primary []byte, startTS uint64) error {
	const attempts = 8
	var last error
	for i := 0; i < attempts; i++ {
		err := c.router.Prewrite(ctx, pid, muts, primary, startTS, c.ttlMillis)
		if err == nil {
			return nil
		}
		last = err
		l, lockedKey, ok := IsLocked(err)
		if !ok {
			return err // a write conflict is final; only locks are resolvable
		}
		st, rerr := c.router.Resolve(ctx, lockedKey, l, c.now())
		if rerr != nil {
			return rerr
		}
		if st == StatusPending {
			// The holder is alive and inside its TTL. Back off rather than
			// killing a transaction for being slow.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(5*(i+1)) * time.Millisecond):
			}
		}
	}
	return last
}

// commit1PC is the single-partition path.
//
// One partition is already atomic — the whole batch is one Raft entry — so
// there is nothing for 2PC to coordinate. Prewrite and commit still both
// run, because the conflict check lives in prewrite.
func (t *Txn) commit1PC(ctx context.Context, pid uint32, muts []Mutation) (uint64, error) {
	primary := muts[0].Key
	if err := t.c.prewriteResolving(ctx, pid, muts, primary, t.startTS); err != nil {
		return 0, err
	}
	commitTS, err := t.c.tso.Timestamp(ctx)
	if err != nil {
		return 0, err
	}
	if err := t.checkCommitTS(commitTS); err != nil {
		return 0, err
	}
	if err := t.c.router.Commit(ctx, pid, keysOf(muts), t.startTS, commitTS); err != nil {
		return 0, err
	}
	return commitTS, nil
}

// checkCommitTS refuses a commit timestamp that is not above our own start.
//
// It cannot happen from a correct oracle — the commit timestamp is requested
// strictly after the start timestamp — and it is checked anyway because of
// what it costs when it does. A commit landing BELOW a live transaction's
// snapshot is invisible to that transaction's read AND to prewrite's
// conflict check, which asks only whether a key was committed after our
// start_ts. The overwrite is then allowed and reports success: a lost update
// with nothing anywhere to show for it.
//
// Failing here turns an oracle regression into an error a caller can see.
func (t *Txn) checkCommitTS(commitTS uint64) error {
	if commitTS > t.startTS {
		return nil
	}
	return fmt.Errorf(
		"txn: commit timestamp %d is not above start timestamp %d — the "+
			"timestamp oracle went backwards, and a commit below a live "+
			"snapshot is a lost update that no conflict check can catch",
		commitTS, t.startTS)
}

// commit2PC is Percolator.
func (t *Txn) commit2PC(ctx context.Context, pids []uint32, byPID map[uint32][]Mutation) (uint64, error) {
	primaryPID := pids[0]
	primary := byPID[primaryPID][0].Key

	// Phase 1a: prewrite the PRIMARY, alone and first.
	//
	// This ordering is not an optimisation, it is required for correctness.
	// A resolver asked about an in-doubt secondary looks at the primary; if
	// the primary has neither a lock nor a record, it concludes the
	// transaction was rolled back. Prewriting in parallel makes that
	// conclusion WRONG — a secondary's lock can land before the primary's,
	// and a reader arriving in that window rolls back half a transaction
	// that then goes on to commit. Prewriting the primary first makes "a
	// secondary lock exists" imply "the primary lock existed", which is
	// what the resolver's rule depends on.
	if err := t.c.prewriteResolving(ctx, primaryPID, byPID[primaryPID], primary, t.startTS); err != nil {
		return 0, err
	}

	// Phase 1b: the secondaries, in parallel. A conflict anywhere aborts.
	//
	// Nothing is cleaned up on failure. Percolator leaves the locks for the
	// next reader or the TTL; an eager rollback adds a failure path whose
	// own failure leaves precisely the state lazy resolution already
	// handles.
	secondaries := pids[1:]
	var wg sync.WaitGroup
	errs := make([]error, len(secondaries))
	for i, pid := range secondaries {
		wg.Add(1)
		go func(i int, pid uint32) {
			defer wg.Done()
			errs[i] = t.c.prewriteResolving(ctx, pid, byPID[pid], primary, t.startTS)
		}(i, pid)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return 0, err
		}
	}

	// Phase 2. The commit timestamp comes AFTER every prewrite succeeded.
	// Taking it earlier would let this transaction commit at a point before
	// conflicts it had not yet detected, and two transactions could
	// interleave into an order neither of them observed.
	commitTS, err := t.c.tso.Timestamp(ctx)
	if err != nil {
		return 0, err
	}
	if err := t.checkCommitTS(commitTS); err != nil {
		return 0, err
	}

	// The primary first. This is THE atomic decision point: once it
	// SUCCEEDS, the transaction is committed no matter what happens next.
	//
	// Its failure is the other way final. The commit is refused with
	// ErrAlreadyRolledBack when a resolver has already found this primary's
	// lock expired and written the rollback record — the transaction is
	// dead. Reporting that refusal as a commit is the tear: the caller
	// would believe the transfer landed, and the secondaries would be
	// rolled forward (here, or by the next resolver) into a transaction
	// that aborted. The rollback record on the primary is what stops any
	// later resolver from doing the same; these secondaries stay locked
	// until one is rolled back from it.
	if err := t.c.router.Commit(ctx, primaryPID, keysOf(byPID[primaryPID]), t.startTS, commitTS); err != nil {
		driftLog("[DEBUG-drift] txn %d: primary commit FAILED pid=%d key=%x commit_ts=%d: %v",
			t.startTS, primaryPID, primary, commitTS, err)
		return 0, err
	}
	driftLog("[DEBUG-drift] txn %d: primary committed pid=%d key=%x commit_ts=%d secondaries=%v",
		t.startTS, primaryPID, primary, commitTS, secondaries)

	// The secondaries are roll-forward. A reader that arrives before they
	// land resolves them from the primary, so a failure here is a delay,
	// not a loss — which is why they are not waited on.
	//
	// They are only safe to send BECAUSE the primary committed above: had
	// it been refused, these would be the one path that could still write
	// the secondary ahead of any reader seeing the rollback.
	for _, pid := range pids[1:] {
		pid := pid
		go func() {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := t.c.router.Commit(cctx, pid, keysOf(byPID[pid]), t.startTS, commitTS); err != nil {
				t.c.secondaryCommitFailures.Add(1)
			}
		}()
	}
	return commitTS, nil
}

// Rollback abandons the transaction. It is best-effort by design: anything
// it fails to clean up is resolved by the next reader or by TTL expiry.
func (t *Txn) Rollback(ctx context.Context) error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return nil
	}
	t.done = true
	muts := make([]Mutation, 0, len(t.muts))
	for _, m := range t.muts {
		muts = append(muts, m)
	}
	t.mu.Unlock()

	byPID := map[uint32][][]byte{}
	var routeErrs []error
	for _, m := range muts {
		pid, err := t.c.router.RouteKey(ctx, m.Key)
		if err != nil {
			// Collected, not skipped: silently dropping a partition
			// reports success while its locks are still held, and the
			// next reader must then resolve what this call claimed to
			// clean up.
			routeErrs = append(routeErrs, fmt.Errorf("txn: rollback route key %x: %w", m.Key, err))
			continue
		}
		byPID[pid] = append(byPID[pid], m.Key)
	}
	var first error
	for pid, keys := range byPID {
		if err := t.c.router.Rollback(ctx, pid, keys, t.startTS); err != nil && first == nil {
			first = err
		}
	}
	return errors.Join(append(routeErrs, first)...)
}

func keysOf(muts []Mutation) [][]byte {
	out := make([][]byte, 0, len(muts))
	for _, m := range muts {
		out = append(out, m.Key)
	}
	return out
}

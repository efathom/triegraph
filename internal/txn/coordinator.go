package txn

import (
	"bytes"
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
		if errors.Is(err, ErrMoved) {
			// The key's partition moved under this read, or the routed
			// partition is a merged-away donor holding pre-merge rows.
			// The router has invalidated the directory; wait for it to
			// catch up, then re-route through the next Get.
			if werr := waitMoved(ctx, &backoff); werr != nil {
				return nil, false, fmt.Errorf("txn: read %x after a move: %w", key, werr)
			}
			continue
		}
		l, lockedKey, ok := IsLocked(err)
		if !ok {
			return nil, false, err
		}
		st, rerr := c.router.Resolve(ctx, lockedKey, l, c.now())
		if rerr != nil {
			if errors.Is(rerr, ErrMoved) {
				if werr := waitMoved(ctx, &backoff); werr != nil {
					return nil, false, fmt.Errorf("txn: resolve %x after a move: %w", lockedKey, werr)
				}
				continue // the lock's partition moved; re-route the read
			}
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

// keyGroup is a set of routing keys that currently share one partition.
type keyGroup struct {
	pid  uint32
	keys [][]byte
}

// mutGroup is a set of mutations that currently share one partition.
type mutGroup struct {
	pid  uint32
	muts []Mutation
}

// maxMovedRounds bounds how many topology moves one step survives before
// the transaction gives up. Churn is finite, and aborting is safe: a
// refused step did not apply, and lazy resolution cleans up its locks.
const maxMovedRounds = 64

// routeKeys groups keys by the partition they route to now, ascending by
// pid so two runs over the same directory agree.
func (c *Coordinator) routeKeys(ctx context.Context, keys [][]byte) ([]keyGroup, error) {
	byPID := map[uint32][][]byte{}
	for _, k := range keys {
		pid, err := c.router.RouteKey(ctx, k)
		if err != nil {
			return nil, err
		}
		byPID[pid] = append(byPID[pid], k)
	}
	pids := make([]uint32, 0, len(byPID))
	for pid := range byPID {
		pids = append(pids, pid)
	}
	sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
	out := make([]keyGroup, 0, len(pids))
	for _, pid := range pids {
		out = append(out, keyGroup{pid: pid, keys: byPID[pid]})
	}
	return out, nil
}

// routeMutations is routeKeys over mutations.
func (c *Coordinator) routeMutations(ctx context.Context, muts []Mutation) ([]mutGroup, error) {
	byPID := map[uint32][]Mutation{}
	for _, m := range muts {
		pid, err := c.router.RouteKey(ctx, m.Key)
		if err != nil {
			return nil, err
		}
		byPID[pid] = append(byPID[pid], m)
	}
	pids := make([]uint32, 0, len(byPID))
	for pid := range byPID {
		pids = append(pids, pid)
	}
	sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
	out := make([]mutGroup, 0, len(pids))
	for _, pid := range pids {
		out = append(out, mutGroup{pid: pid, muts: byPID[pid]})
	}
	return out, nil
}

// primaryFirst moves the group containing the primary key to the front.
//
// The order is a correctness requirement, not a preference: a resolver that
// meets a secondary lock and finds no primary lock concludes the
// transaction was rolled back, so a secondary must never be staged or
// committed before the primary's lock exists.
func primaryFirst(groups []mutGroup, primary []byte) []mutGroup {
	for i := range groups {
		for _, m := range groups[i].muts {
			if bytes.Equal(m.Key, primary) {
				if i != 0 {
					g := groups[i]
					copy(groups[1:i+1], groups[0:i])
					groups[0] = g
				}
				return groups
			}
		}
	}
	return groups
}

// retryKeyed applies step to every group a move scattered keys into. Each
// refusal carries txn.ErrMoved, which GUARANTEES the step did not apply — a
// stale-routed or sealed partition, never a network failure or a verdict.
// Re-routing and re-issuing is therefore safe, and CommitKeys and
// RollbackKeys are idempotent, so a retry that meets a decision already
// recorded succeeds. A single key can never be scattered, so every step
// degrades to per-key retries; ordering between groups is the caller's
// business (a primary is committed before its secondaries, not here).
func (c *Coordinator) retryKeyed(ctx context.Context, err error, keys [][]byte,
	step func(pid uint32, keys [][]byte) error) error {
	if !errors.Is(err, ErrMoved) {
		return err
	}
	var backoff = 10 * time.Millisecond
	pending := []keyGroup{{keys: keys}}
	var first error
	for round := 0; len(pending) > 0; round++ {
		if round >= maxMovedRounds {
			return fmt.Errorf("%w: still moving after %d re-routes", err, maxMovedRounds)
		}
		g := pending[0]
		pending = pending[1:]
		groups, rerr := c.routeKeys(ctx, g.keys)
		if rerr != nil {
			return rerr
		}
		for _, grp := range groups {
			if werr := waitMoved(ctx, &backoff); werr != nil {
				return fmt.Errorf("%w: %w", err, werr)
			}
			stepErr := step(grp.pid, grp.keys)
			switch {
			case stepErr == nil:
			case errors.Is(stepErr, ErrMoved):
				pending = append(pending, keyGroup{keys: grp.keys})
			default:
				if first == nil {
					first = stepErr
				}
			}
		}
	}
	return first
}

// waitMoved backs off after a step was refused for a moved key, growing the
// wait so the directory refresh the refusal triggered has time to land.
// Bounded by ctx, never by an attempt count: the move is committed, and
// either the directory catches up or the caller gives up. Giving up is
// safe — a refused step did not apply, and an undecided 2PC is rolled back
// lazily.
func waitMoved(ctx context.Context, backoff *time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(*backoff):
	}
	if *backoff < 250*time.Millisecond {
		*backoff *= 2
	}
	return nil
}

// prewriteResolving stages a partition's mutations, resolving any lock
// that blocks it and re-routing when a split or merge moved a key. A
// scatter is applied primary-group first: a secondary lock must never
// exist before the primary's.
func (c *Coordinator) prewriteResolving(ctx context.Context, pid uint32, muts []Mutation,
	primary []byte, startTS uint64) error {
	var backoff = 10 * time.Millisecond
	pending := []mutGroup{{pid: pid, muts: muts}}
	for round := 0; len(pending) > 0; round++ {
		if round >= maxMovedRounds {
			return fmt.Errorf("txn: prewrite still moving after %d re-routes", maxMovedRounds)
		}
		g := pending[0]
		pending = pending[1:]
		err := c.prewriteWithLocks(ctx, g.pid, g.muts, primary, startTS)
		if err == nil {
			continue
		}
		if !errors.Is(err, ErrMoved) {
			return err
		}
		groups, rerr := c.routeMutations(ctx, g.muts)
		if rerr != nil {
			return rerr
		}
		if werr := waitMoved(ctx, &backoff); werr != nil {
			return fmt.Errorf("%w: %w", err, werr)
		}
		// The primary's fresh group goes before everything already queued:
		// those are secondaries and must not precede it.
		pending = append(primaryFirst(groups, primary), pending...)
	}
	return nil
}

// prewriteWithLocks is prewriteResolving without the move handling: it
// resolves locks with the bounded retry that keeps two coordinators off
// each other's first key. An ErrMoved from its own Resolve is returned
// untouched for prewriteResolving to re-route.
//
// Without the lock resolution, two transactions touching the same keys back
// to back deadlock: the first one's secondary commit is asynchronous, so the
// second one's prewrite meets a live lock — and the lock will not clear
// until that commit lands, which it cannot, because the prewrite has by then
// taken the key. Percolator's paper leaves resolution to readers; every
// production implementation resolves on the write path too, for exactly this
// reason.
func (c *Coordinator) prewriteWithLocks(ctx context.Context, pid uint32, muts []Mutation,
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
	// A split during prewrite can scatter the group, and one Raft entry is
	// then impossible. The common case stays a single atomic batch; a
	// scattered one finishes in 2PC's order — the primary key decides, the
	// rest roll forward.
	groups, err := t.c.routeMutations(ctx, muts)
	if err != nil {
		return 0, err
	}
	if len(groups) == 1 {
		if err := t.commitKeys(ctx, groups[0].pid, keysOf(muts), commitTS); err != nil {
			return 0, err
		}
		return commitTS, nil
	}
	if err := t.commitDecision(ctx, primary, commitTS); err != nil {
		return 0, err
	}
	t.commitSecondaries(ctx, primary, map[uint32][]Mutation{pid: muts}, commitTS)
	return commitTS, nil
}

// commitKeys commits a partition's keys, re-routing pieces of it when a
// move scattered them. A single-key call can never scatter, so it degrades
// to a bounded re-route of that one key.
func (t *Txn) commitKeys(ctx context.Context, pid uint32, keys [][]byte, commitTS uint64) error {
	err := t.c.router.Commit(ctx, pid, keys, t.startTS, commitTS)
	if !errors.Is(err, ErrMoved) {
		return err
	}
	return t.c.retryKeyed(ctx, err, keys, func(pid uint32, ks [][]byte) error {
		return t.c.router.Commit(ctx, pid, ks, t.startTS, commitTS)
	})
}

// commitDecision commits the PRIMARY key alone — the transaction's atomic
// decision point — re-routing it if the topology moved under it.
//
// Its failure is final in the other direction: the commit is refused with
// ErrAlreadyRolledBack when a resolver has already found this primary's
// lock expired and written the rollback record, and the transaction is
// dead. Reporting that refusal as a commit is the tear: the caller would
// believe the transfer landed, and the secondaries would be rolled forward
// into a transaction that aborted. The rollback record on the primary is
// what stops any later resolver from doing the same; the secondaries stay
// locked until one is rolled back from it.
func (t *Txn) commitDecision(ctx context.Context, primary []byte, commitTS uint64) error {
	pid, err := t.c.router.RouteKey(ctx, primary)
	if err != nil {
		return err
	}
	return t.commitKeys(ctx, pid, [][]byte{primary}, commitTS)
}

// commitSecondaries schedules every key other than the primary, grouped as
// the caller grouped it, each group retried across a move.
//
// A failure here is a delay, not a loss — a reader that meets a leftover
// secondary lock resolves it from the committed primary — which is why the
// groups are not waited on and the error is only counted.
func (t *Txn) commitSecondaries(ctx context.Context, primary []byte, byPID map[uint32][]Mutation, commitTS uint64) {
	for pid, muts := range byPID {
		keys := make([][]byte, 0, len(muts))
		for _, m := range muts {
			if !bytes.Equal(m.Key, primary) {
				keys = append(keys, m.Key)
			}
		}
		if len(keys) == 0 {
			continue
		}
		pid, keys := pid, keys
		go func() {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := t.commitKeys(cctx, pid, keys, commitTS); err != nil {
				t.c.secondaryCommitFailures.Add(1)
			}
		}()
	}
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

	// The primary's own record is THE atomic decision point: once it
	// SUCCEEDS, the transaction is committed no matter what happens next.
	// Committing it alone (not the whole original primary group) is also
	// what makes a scatter retryable — a single key cannot be split across
	// partitions — and the rest of that group is roll-forward like any
	// secondary.
	if err := t.commitDecision(ctx, primary, commitTS); err != nil {
		driftLog("[DEBUG-drift] txn %d: primary commit FAILED pid=%d key=%x commit_ts=%d: %v",
			t.startTS, primaryPID, primary, commitTS, err)
		return 0, err
	}
	driftLog("[DEBUG-drift] txn %d: primary committed pid=%d key=%x commit_ts=%d secondaries=%v",
		t.startTS, primaryPID, primary, commitTS, secondaries)

	// They are only safe to send BECAUSE the primary committed above: had
	// it been refused, these would be the one path that could still write
	// the secondary ahead of any reader seeing the rollback.
	t.commitSecondaries(ctx, primary, byPID, commitTS)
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
		err := t.c.router.Rollback(ctx, pid, keys, t.startTS)
		if errors.Is(err, ErrMoved) {
			err = t.c.retryKeyed(ctx, err, keys, func(pid uint32, ks [][]byte) error {
				return t.c.router.Rollback(ctx, pid, ks, t.startTS)
			})
		}
		if err != nil && first == nil {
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

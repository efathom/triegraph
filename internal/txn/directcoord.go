package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"triegraph/internal/hlc"
	"triegraph/internal/kv"
)

// This file is the client side of a DIRECT-mode transaction (see direct.go
// for the partition side): a write buffer grouped by partition, and the
// two-phase commit that lands it in the direct keyspace.
//
// The caller routes: every write names its partition, read from the
// directory when the transaction began. Splits and merges are refused while
// a direct lock sits on a row they would move, so a route taken at begin
// stays good for the locks this transaction stages.

// ErrConflict means a prewrite was rejected because another transaction
// wrote or holds one of this transaction's keys. The transaction has been
// rolled back; retrying it from a new start timestamp may succeed. The
// cause (ErrWriteConflict or ErrKeyLocked) stays reachable with errors.Is.
var ErrConflict = errors.New("txn: conflict")

// ErrCommitInDoubt means Commit could not learn whether the primary's
// commit applied before its context ended: the transaction may have
// committed. Its locks are left for resolution, which settles it from the
// primary either way.
var ErrCommitInDoubt = errors.New("txn: commit outcome in doubt")

// ErrAborted means Commit gave up before deciding, for a reason that is no
// verdict on the transaction (a transport failure, an unreachable timestamp
// oracle). Everything it staged was rolled back and nothing committed, so
// retrying it from a new start is safe.
var ErrAborted = errors.New("txn: aborted before commit")

// DirectRouter is how a direct coordinator reaches partitions. Every method
// but Status is one replicated step; cluster.TxnRouter implements it.
type DirectRouter interface {
	// RouteKey reports which partition holds a key now.
	RouteKey(ctx context.Context, key []byte) (uint32, error)
	// DirectPrewrite stages one partition's share (see txn.DirectPrewrite).
	DirectPrewrite(ctx context.Context, pid uint32, muts []Mutation, reads [][]byte,
		vertices []kv.VertexRead, counters []CounterDelta, carried []kv.Op, primary []byte, startTS, ttlMillis uint64) error
	// DirectCommit commits one partition's keys at commitTS; primary marks
	// the partition holding the primary key (see txn.DirectCommit).
	DirectCommit(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) error
	// DirectRollback aborts one partition's keys; primary records the
	// rollback that makes the abort final (see txn.DirectRollback).
	DirectRollback(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS uint64) error
	// Status reads the transaction's decision from its primary, without
	// deciding it.
	Status(ctx context.Context, primary []byte, startTS uint64) (Status, uint64, error)
}

// DirectCoordinator begins direct-mode transactions. Like Coordinator it
// holds no durable state: a transaction it abandons is finished by whoever
// its locks hold up.
type DirectCoordinator struct {
	tso       TSO
	router    DirectRouter
	ttlMillis uint64
	// secondaryBound limits how long Commit waits for its secondaries
	// (SecondaryCommitBound; a test shortens it).
	secondaryBound time.Duration
}

// SecondaryCommitBound is how long Commit waits for its secondaries
// commits once the primary has decided the transaction. Past it Commit
// returns success anyway: the decision stands, and a reader held up by a
// leftover lock rolls it forward from the primary. Without a bound, a
// caller's context with no deadline and one unreachable secondary would
// hang a commit that has already happened.
const SecondaryCommitBound = 10 * time.Second

// NewDirectCoordinator builds a coordinator whose locks expire ttlMillis
// (10 s when zero) after they are staged; see DirectTxn.ttl.
func NewDirectCoordinator(tso TSO, r DirectRouter, ttlMillis uint64) *DirectCoordinator {
	if ttlMillis == 0 {
		ttlMillis = 10_000
	}
	return &DirectCoordinator{tso: tso, router: r, ttlMillis: ttlMillis, secondaryBound: SecondaryCommitBound}
}

// Begin takes a start timestamp: the snapshot every read of the transaction
// is made at.
func (c *DirectCoordinator) Begin(ctx context.Context) (*DirectTxn, error) {
	ts, err := c.tso.Timestamp(ctx)
	if err != nil {
		return nil, fmt.Errorf("txn: begin: %w", err)
	}
	return &DirectTxn{c: c, startTS: ts, parts: map[uint32]*directPart{}}, nil
}

// DirectTxn buffers one direct-mode transaction's writes until Commit.
// Nothing reaches a partition before Commit, so an uncommitted transaction
// holds no locks.
type DirectTxn struct {
	c       *DirectCoordinator
	startTS uint64

	mu    sync.Mutex
	parts map[uint32]*directPart
	done  bool
	// carry names the rows each written partition's commit lands blind
	// with its counters (see SetCarried).
	carry func(pid uint32) []kv.Op
}

// SetCarried has Commit ask carry, once per partition it writes, for rows
// to land with that partition's commit: written blind, unlocked and
// unchecked, never part of the conflict set -- the catalog names the
// partition's rows may use and its log may not carry yet. Only catalog
// rows of the partition are accepted (txn.DirectPrewrite).
func (t *DirectTxn) SetCarried(carry func(pid uint32) []kv.Op) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.carry = carry
}

// directPart is one partition's share of the buffer.
type directPart struct {
	// ops in key order, a later write to a key replacing an earlier one,
	// so an overlaid scan is a seek (kv.OpBuffer; a bulk write buffers in
	// O(N log N)).
	ops      *kv.OpBuffer
	counters map[string]int64
	reads    map[string]bool
	// vertices whose rows the writes depend on: true for every row, false
	// for the label rows only. A full read covers a labels-only one.
	vertices map[uint64]bool
}

func (t *DirectTxn) part(pid uint32) *directPart {
	p, ok := t.parts[pid]
	if !ok {
		p = &directPart{ops: kv.NewOpBuffer(), counters: map[string]int64{},
			reads: map[string]bool{}, vertices: map[uint64]bool{}}
		t.parts[pid] = p
	}
	return p
}

// StartTS is the transaction's snapshot timestamp.
func (t *DirectTxn) StartTS() uint64 { return t.startTS }

// Put buffers a row write on pid.
func (t *DirectTxn) Put(pid uint32, key, val []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.part(pid).ops.Put(kv.Op{Key: bytes.Clone(key), Val: append([]byte{}, val...)})
}

// Delete buffers a row delete on pid.
func (t *DirectTxn) Delete(pid uint32, key []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.part(pid).ops.Put(kv.Op{Key: bytes.Clone(key), Delete: true})
}

// AddCounter buffers a commutative counter delta on pid. Deltas to one key
// add up; they are applied with the commit and never conflict-checked.
func (t *DirectTxn) AddCounter(pid uint32, key []byte, delta int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.part(pid).counters[string(key)] += delta
}

// RecordRead notes a key whose value this transaction's writes depend on:
// prewrite rejects the transaction if it changed after the start, without
// locking it.
func (t *DirectTxn) RecordRead(pid uint32, key []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.part(pid).reads[string(key)] = true
}

// RecordVertex notes a vertex of pid whose rows this transaction's writes
// depend on: every row it owns (a delete), or with labelsOnly its
// label-index rows alone. Prewrite rejects the transaction if any of them
// changed after the start or is locked by another transaction; nothing is
// locked. See txn.DirectPrewrite.
func (t *DirectTxn) RecordVertex(pid uint32, vid uint64, labelsOnly bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	vs := t.part(pid).vertices
	vs[vid] = vs[vid] || !labelsOnly
}

// Get reports the buffered write of key on pid, if there is one: its value,
// or deleted for a buffered delete. buffered is false when the transaction
// has not written key, and the caller reads the store at StartTS.
func (t *DirectTxn) Get(pid uint32, key []byte) (val []byte, deleted, buffered bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.parts[pid]
	if !ok {
		return nil, false, false
	}
	op, ok := p.ops.Get(key)
	if !ok {
		return nil, false, false
	}
	return bytes.Clone(op.Val), op.Delete, true
}

// Buffered lists the buffered writes on pid under prefix, sorted by key, for
// overlaying a scan of the store at StartTS. A delete is an op with Delete
// set.
func (t *DirectTxn) Buffered(pid uint32, prefix []byte) []kv.Op {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.parts[pid]
	if !ok {
		return nil
	}
	return p.ops.Range(prefix)
}

// Overlay is the buffer as a kv.Overlay over every partition: keys are
// full keys, and a key's partition is its prefix. A read of the store at
// StartTS through it sees this transaction's own writes.
func (t *DirectTxn) Overlay() kv.Overlay { return directOverlay{t} }

type directOverlay struct{ t *DirectTxn }

func (o directOverlay) Get(key []byte) ([]byte, bool, bool) {
	if len(key) < kv.PIDLen {
		return nil, false, false
	}
	return o.t.Get(binary.BigEndian.Uint32(key), key)
}

func (o directOverlay) Range(prefix []byte) []kv.Op {
	if len(prefix) < kv.PIDLen {
		// No partition named: every partition's ops under it, in key
		// order -- which is pid order, since the pid leads the key.
		o.t.mu.Lock()
		pids := make([]uint32, 0, len(o.t.parts))
		for pid := range o.t.parts {
			pids = append(pids, pid)
		}
		o.t.mu.Unlock()
		sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
		var out []kv.Op
		for _, pid := range pids {
			out = append(out, o.t.Buffered(pid, prefix)...)
		}
		return out
	}
	return o.t.Buffered(binary.BigEndian.Uint32(prefix), prefix)
}

// Rollback abandons the transaction. Nothing is staged before Commit, so
// there is nothing on any partition to undo.
func (t *DirectTxn) Rollback(context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.done = true
	return nil
}

// directShare is one partition's share, frozen for the commit.
type directShare struct {
	pid      uint32
	muts     []Mutation
	reads    [][]byte
	vertices []kv.VertexRead
	counters []CounterDelta
	carried  []kv.Op
}

// freeze takes the buffer for the commit, partitions in pid order and each
// share's keys sorted, and finishes the transaction.
func (t *DirectTxn) freeze() ([]directShare, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return nil, errors.New("txn: already finished")
	}
	t.done = true
	shares := make([]directShare, 0, len(t.parts))
	for pid, p := range t.parts {
		s := directShare{pid: pid}
		for _, op := range p.ops.All() { // in key order
			m := Mutation{Key: op.Key, Value: op.Val, Kind: KindPut}
			if op.Delete {
				m = Mutation{Key: op.Key, Kind: KindDelete}
			}
			s.muts = append(s.muts, m)
		}
		for k := range p.reads {
			// A key it writes is checked as a write.
			if _, written := p.ops.Get([]byte(k)); !written {
				s.reads = append(s.reads, []byte(k))
			}
		}
		sort.Slice(s.reads, func(i, j int) bool { return bytes.Compare(s.reads[i], s.reads[j]) < 0 })
		for vid, full := range p.vertices {
			s.vertices = append(s.vertices, kv.VertexRead{PID: pid, VID: vid, LabelsOnly: !full})
		}
		sort.Slice(s.vertices, func(i, j int) bool { return s.vertices[i].VID < s.vertices[j].VID })
		for k, d := range p.counters {
			if d != 0 {
				s.counters = append(s.counters, CounterDelta{Key: []byte(k), Delta: d})
			}
		}
		sort.Slice(s.counters, func(i, j int) bool { return bytes.Compare(s.counters[i].Key, s.counters[j].Key) < 0 })
		if len(s.counters) > 0 && len(s.muts) == 0 {
			// A partition's deltas ride on one of its locks; with no write
			// there they would have nothing to be applied with.
			return nil, fmt.Errorf("txn: partition %d has counter deltas but no writes", pid)
		}
		shares = append(shares, s)
	}
	sort.Slice(shares, func(i, j int) bool { return shares[i].pid < shares[j].pid })
	return shares, nil
}

// Commit makes the transaction's writes visible at the returned commit
// timestamp, all or nothing.
//
// A transaction with no writes commits at its start timestamp and touches
// nothing. Otherwise: the primary is the smallest key written; every
// written partition is prewritten, the primary's first and the rest in pid
// order, and only then is every recorded read validated (see below); any
// rejection rolls back everything prewritten and returns ErrConflict (or
// ErrTxnTooLarge, which no retry cures, or ErrAborted for a failure that is
// no verdict). Then a commit timestamp, the
// primary's partition's commit — the decision — and the secondaries', which
// are retried until ctx ends or SecondaryCommitBound passes and never fail
// the commit: the decision is made, and a reader held up by a leftover lock
// rolls it forward. A refused primary commit rolls everything back.
func (t *DirectTxn) Commit(ctx context.Context) (uint64, error) {
	shares, err := t.freeze()
	if err != nil {
		return 0, err
	}
	// Outside the buffer's lock: the hook may read the buffer (what the
	// partition's rows name).
	t.mu.Lock()
	carry := t.carry
	t.mu.Unlock()
	for i := range shares {
		if carry != nil && len(shares[i].muts) > 0 {
			shares[i].carried = carry(shares[i].pid)
		}
	}
	var primary []byte
	primaryAt := -1
	for i, s := range shares {
		if len(s.muts) > 0 && (primary == nil || bytes.Compare(s.muts[0].Key, primary) < 0) {
			primary, primaryAt = s.muts[0].Key, i
		}
	}
	if primary == nil {
		return t.startTS, nil // read-only: reads at a snapshot need no validation
	}
	// The primary's partition first: a secondary lock must never exist
	// without the primary's, or a resolver reading the primary would find
	// nothing and roll the transaction back under its coordinator.
	order := append([]directShare{shares[primaryAt]}, shares[:primaryAt]...)
	order = append(order, shares[primaryAt+1:]...)

	// Writes first, every partition's, the primary's before the rest; then
	// every recorded read, validated only once all of the writes are
	// locked. A read validated earlier could pass before a crossing
	// transaction locks the key it read, while that transaction's own read
	// passed before this one locked its write -- and both would commit.
	// Validated after, of two crossing transactions the later validator
	// meets the other's lock or commit. The last write prewrite carries
	// its own partition's reads, since every other lock is in place by
	// the time it applies; the rest go in a step of their own.
	var writes, readOnly []directShare
	for _, s := range order {
		if len(s.muts) > 0 {
			writes = append(writes, s)
		}
	}
	last := writes[len(writes)-1].pid
	for _, s := range order {
		if s.pid != last && (len(s.reads) > 0 || len(s.vertices) > 0) {
			readOnly = append(readOnly, s)
		}
	}
	r := t.c.router
	refused := func(s directShare, err error) error {
		if errors.Is(err, ErrWriteConflict) || errors.Is(err, ErrKeyLocked) {
			return fmt.Errorf("%w: partition %d: %w", ErrConflict, s.pid, err)
		}
		if !IsRejection(err) {
			// Not a verdict -- a transport failure, say. Everything was
			// rolled back and nothing committed, so a retry is safe.
			return fmt.Errorf("%w: partition %d: %w", ErrAborted, s.pid, err)
		}
		return err
	}
	for i, s := range writes {
		var reads [][]byte
		var vertices []kv.VertexRead
		if s.pid == last {
			reads, vertices = s.reads, s.vertices
		}
		err := r.DirectPrewrite(ctx, s.pid, s.muts, reads, vertices, s.counters, s.carried, primary, t.startTS, t.ttl())
		if err == nil {
			continue
		}
		// Up to and including the one that failed: a transport error can
		// hide an applied prewrite, and rolling back a partition that holds
		// nothing of ours is harmless.
		t.rollbackShares(ctx, writes[:i+1])
		return 0, refused(s, err)
	}
	for _, s := range readOnly {
		// No mutations: the step only validates, and stages nothing.
		if err := r.DirectPrewrite(ctx, s.pid, nil, s.reads, s.vertices, nil, nil, primary, t.startTS, t.ttl()); err != nil {
			t.rollbackShares(ctx, writes)
			return 0, refused(s, err)
		}
	}

	commitTS, err := t.c.tso.Timestamp(ctx)
	if err == nil && commitTS <= t.startTS {
		err = fmt.Errorf("txn: commit timestamp %d is not above start timestamp %d — the timestamp oracle went backwards",
			commitTS, t.startTS)
	}
	if err != nil {
		t.rollbackShares(ctx, order)
		return 0, fmt.Errorf("%w: commit timestamp: %w", ErrAborted, err)
	}

	if commitStage != nil {
		commitStage(StageBeforePrimary, len(writes))
	}
	if err := t.commitPrimary(ctx, order[0], primary, commitTS); err != nil {
		if IsRejection(err) {
			// Refused, so not committed: ErrNoLock is a resolver having
			// rolled the primary back after its TTL, anything else a
			// verdict no retry changes. Release every lock now rather than
			// hold readers back until the TTL. Safe even if the primary
			// had somehow committed: DirectRollback refuses then.
			t.rollbackShares(ctx, order)
		}
		return 0, err
	}
	if commitStage != nil {
		commitStage(StageAfterPrimary, len(writes))
	}
	t.commitSecondaries(ctx, order[1:], commitTS)
	return commitTS, nil
}

// ttl is the TTL for locks staged now.
//
// A lock's TTL counts from its transaction's start timestamp, while what it
// has to outlast is the commit, which begins now. A transaction that had
// been open longer than the configured TTL staged locks already expired,
// and the first reader to meet one rolled back a commit in full flow.
func (t *DirectTxn) ttl() uint64 {
	elapsed := time.Now().UnixMilli() - hlc.Physical(t.startTS)
	return t.c.ttlMillis + uint64(max(elapsed, 0))
}

// commitPrimary commits the primary's partition, retrying a failure that
// is not a verdict: an unanswered commit may or may not have applied, and a
// retry is idempotent (it finds the decision recorded). It must apply
// before the transaction can be reported committed.
//
// Each retry goes where the primary is NOW. A partition is neither split
// nor merged while this transaction holds a lock on a row that would move,
// so a share that has moved at all -- ErrMoved, or a partition that is gone
// -- has been decided already, by an earlier attempt of this commit or by a
// resolver, and its record moved with the primary. All that is left is to
// learn which, so the primary's new owner is asked about the primary alone.
func (t *DirectTxn) commitPrimary(ctx context.Context, s directShare, primary []byte, commitTS uint64) error {
	backoff := 5 * time.Millisecond
	pid, keys := s.pid, keysOf(s.muts)
	for {
		err := t.c.router.DirectCommit(ctx, pid, keys, true, t.startTS, commitTS)
		if err == nil {
			return nil
		}
		if IsRejection(err) {
			if errors.Is(err, ErrNoLock) {
				return fmt.Errorf("txn: transaction %d was rolled back before its commit applied: %w", t.startTS, err)
			}
			return fmt.Errorf("txn: commit partition %d: %w", pid, err)
		}
		if errors.Is(err, ErrMoved) {
			keys = [][]byte{primary}
		}
		// A route that cannot be had now (no directory, a key in no known
		// range) leaves the last one: this is a retry loop, and a partition
		// that does not own the primary refuses.
		if at, rerr := t.c.router.RouteKey(ctx, primary); rerr == nil && at != pid {
			pid, keys = at, [][]byte{primary}
		}
		if werr := sleepCtx(ctx, &backoff); werr != nil {
			return fmt.Errorf("%w: transaction %d: %w (last: %w)", ErrCommitInDoubt, t.startTS, werr, err)
		}
	}
}

// commitSecondaries commits every other written partition, in parallel,
// each retried until it applies, ctx ends or SecondaryCommitBound passes. ErrNoLock means a resolver got
// there first. Nothing here fails the transaction: the primary decided it.
func (t *DirectTxn) commitSecondaries(ctx context.Context, shares []directShare, commitTS uint64) {
	ctx, cancel := context.WithTimeout(ctx, t.c.secondaryBound)
	defer cancel()
	var wg sync.WaitGroup
	for _, s := range shares {
		if len(s.muts) == 0 {
			continue // reads only: nothing was locked
		}
		wg.Add(1)
		go func(s directShare) {
			defer wg.Done()
			backoff := 5 * time.Millisecond
			for {
				err := t.c.router.DirectCommit(ctx, s.pid, keysOf(s.muts), false, t.startTS, commitTS)
				if err == nil || IsRejection(err) || errors.Is(err, ErrMoved) {
					// Committed; already resolved; a verdict a retry cannot
					// change; or moved, which no row of this share can be while
					// its lock is held, so it is resolved too.
					return
				}
				if sleepCtx(ctx, &backoff) != nil {
					return
				}
			}
		}(s)
	}
	wg.Wait()
}

// rollbackShares rolls back every written partition among shares, the
// primary's (first) marked primary so the abort is final before any
// secondary lock goes. Best effort, on a context that outlives the
// caller's for a moment: what it misses, a resolver finishes after the TTL.
func (t *DirectTxn) rollbackShares(ctx context.Context, shares []directShare) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for i, s := range shares {
		if len(s.muts) == 0 {
			continue
		}
		err := t.c.router.DirectRollback(rctx, s.pid, keysOf(s.muts), i == 0, t.startTS)
		if i == 0 && (errors.Is(err, ErrAlreadyCommitted) || errors.Is(err, ErrAlreadyRolledBack)) {
			// The primary has committed (across the wire the two are one
			// class, and a rollback is never refused for the other): the
			// secondaries must be rolled forward, never back.
			return
		}
	}
}

// sleepCtx waits out a backoff, doubling it up to 250 ms.
func sleepCtx(ctx context.Context, backoff *time.Duration) error {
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

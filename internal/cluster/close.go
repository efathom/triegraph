package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// defaultCloseInterval is how often an idle partition's time is closed
// when Config.CloseInterval is zero.
const defaultCloseInterval = time.Second

// applyClose advances the partition's newest timestamp and nothing else.
// Same rule as every timestamped command: the freshness check comes
// first, so a stale close is refused and records nothing; an accepted one
// records only the applied state, in one batch with L.
//
// Listeners hear of it with no ops: a consumer ordering events by
// timestamp learns that time on this partition has reached store_ts.
func (n *Node) applyClose(pid uint32, index uint64, c *rpc.CloseCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	// A sealed partition is fenced against every mutating command, and a
	// close advancing a donor awaiting retirement is one. The rejection is
	// recorded like any non-stale verdict, so L and the index still move.
	if err := n.requireUnsealed(pid); err != nil {
		return n.rejectTxn(pid, index, c.GetStoreTs(), err)
	}
	if err := n.landApplied(pid, index, c.GetStoreTs(), nil); err != nil {
		return err
	}
	n.notifyApplied(pid, c.GetStoreTs(), index, nil)
	return nil
}

// proposeClose replicates a close of pid at a fresh store timestamp, or at
// first (0: allocate one) when the caller took one for several closes.
func (n *Node) proposeClose(ctx context.Context, pid uint32, first uint64) error {
	return n.proposeWith(ctx, pid, proposeOpts{first: first, idempotent: true}, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Close{
			Close: &rpc.CloseCommand{StoreTs: ts},
		}})
	})
}

// Settle returns once this replica's published L for pid is at or above
// ts, so a read of pid at ts here is final: nothing stamped at or below ts
// can still apply, and no transaction that could commit at or below ts
// still holds a lock here. Without it a read at a fresh timestamp is not
// repeatable -- another node's write, stamped just below it and still on
// its way through the log, is above L and lands after the read -- and a
// snapshot built at ts would miss a change the delta stream reports at or
// below ts, which a consumer of "snapshot + every change after it" then
// never applies.
//
// When L is already past, it costs nothing. When raw L is behind, it
// proposes a close from this node (raft forwards a follower's proposal; one
// dropped for want of a leader is retried until ctx ends): its timestamp is
// minted after ts, and ProposeWait returns once THIS replica has applied
// it. A sealed partition refuses the close but still moves L (see
// applyClose), so L is checked rather than the verdict.
//
// What then holds published L below ts is a direct transaction's lock
// with a start at or below ts (see closedTS). Settle waits for it, and
// resolves it once its TTL has run out: see settleLocks.
func (n *Node) Settle(ctx context.Context, pid uint32, ts uint64) error {
	if !n.data.Managed() {
		return nil
	}
	if l, err := n.ClosedTS(pid); err != nil || l >= ts {
		return err
	}
	raw, err := n.newestTS(pid)
	if err != nil {
		return err
	}
	if raw < ts {
		// Through drops: a partition a split created a moment ago, or one
		// mid-election, has no leader to forward to yet, and a rebuild is
		// worth waiting for one.
		perr := n.proposeThroughDrops(ctx, pid, func(ts uint64) ([]byte, error) {
			return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Close{
				Close: &rpc.CloseCommand{StoreTs: ts},
			}})
		})
		raw, err = n.newestTS(pid)
		switch {
		case err != nil:
			return err
		case raw >= ts:
		case perr != nil:
			return fmt.Errorf("cluster: partition %d: settle through %d (L %d): %w", pid, ts, raw, perr)
		default:
			return fmt.Errorf("cluster: partition %d: L is %d after a close, below %d: the timestamp source is behind the read", pid, raw, ts)
		}
	}
	return n.settleLocks(ctx, pid, ts)
}

// settlePoll is how often settleLocks re-reads the locks holding L back.
const settlePoll = 5 * time.Millisecond

// settleProbe is how often settleLocks asks the primary of a lock still
// inside its TTL whether its transaction has committed: a coordinator that
// died after its primary commit would otherwise hold readers for the TTL.
const settleProbe = 100 * time.Millisecond

// settleLocks waits, with raw L already at or past ts, until no lock holds
// pid's published L below ts.
//
// A lock with start <= ts holds it back. Once its TTL has run out the
// coordinator is presumed gone, and the lock is resolved from its primary
// (resolveDirectLocks). While the TTL runs the coordinator may still
// commit, and the wait is for that -- but every settleProbe the primary is
// asked anyway, and a decided transaction's lock is finished at once:
// acting on a recorded decision needs no expiry, only deciding does.
// Bounded by ctx.
func (n *Node) settleLocks(ctx context.Context, pid uint32, ts uint64) error {
	r := &TxnRouter{Node: n, PD: n.pd.Load()}
	var (
		lastErr   error
		lastProbe time.Time
	)
	for {
		l, err := n.ClosedTS(pid)
		if err != nil || l >= ts {
			return err
		}
		now := uint64(time.Now().UnixMilli())
		probe := time.Since(lastProbe) >= settleProbe
		if probe {
			lastProbe = time.Now()
		}
		for _, h := range n.heldTransactions(pid) {
			if h.lock.StartTS > ts {
				continue
			}
			// An expired lock is resolved at once; after a failure, at the
			// probe's pace.
			expired := h.lock.Expired(now)
			if !probe && (!expired || lastErr != nil) {
				continue
			}
			if err := resolveDirectLocks(ctx, r, pid, h, expired); err != nil {
				lastErr = err
			}
		}
		if l, err := n.ClosedTS(pid); err != nil || l >= ts {
			return err
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("cluster: partition %d: settle through %d: held back by a transaction's lock: %w (last resolution: %w)",
					pid, ts, ctx.Err(), lastErr)
			}
			return fmt.Errorf("cluster: partition %d: settle through %d: held back by a transaction's lock: %w",
				pid, ts, ctx.Err())
		case <-time.After(settlePoll):
		}
	}
}

// heldTransaction is the direct locks one transaction holds on a
// partition: the keys, and one of the locks, for what they all share.
type heldTransaction struct {
	lock    txn.Lock
	keys    [][]byte
	primary bool // the transaction's primary is among the keys
}

// heldTransactions is pid's held locks, by transaction.
func (n *Node) heldTransactions(pid uint32) []*heldTransaction {
	var out []*heldTransaction
	byStart := map[uint64]*heldTransaction{}
	for _, h := range n.HeldLocks(pid) {
		t, ok := byStart[h.Lock.StartTS]
		if !ok {
			t = &heldTransaction{lock: h.Lock}
			byStart[h.Lock.StartTS] = t
			out = append(out, t)
		}
		t.keys = append(t.keys, h.Key)
		t.primary = t.primary || h.Lock.IsPrimary(h.Key)
	}
	return out
}

// resolveDirectLocks finishes the locks a transaction holds on pid from
// its decision, read from the primary: committed rolls the keys forward at
// the recorded commit timestamp, rolled back removes them. An undecided
// transaction is left alone unless its locks have expired; then it is
// rolled back at its PRIMARY first -- the record
// that makes the abort final, and that its coordinator's commit then
// cannot get past -- and the decision re-read: the rollback is refused
// when the primary committed meanwhile. A step that finds a lock already
// gone (ErrNoLock) has nothing left to do: another finished them.
//
// All of them in ONE command, as the coordinator's own commit is. A
// vertex's rows are locked together so that a split sees, from any one of
// them, that the vertex may not move yet (lockIndex.inRange); finishing
// them a key at a time would leave some held alone.
func resolveDirectLocks(ctx context.Context, r *TxnRouter, pid uint32, h *heldTransaction, expired bool) error {
	l := h.lock
	// Three rounds suffice: an undecided transaction is decided by the
	// first, and the second acts on the decision.
	for range 3 {
		st, commitTS, err := r.Status(ctx, l.Primary, l.StartTS)
		if err != nil {
			return err
		}
		switch st {
		case txn.StatusCommitted:
			err := r.DirectCommit(ctx, pid, h.keys, h.primary, l.StartTS, commitTS)
			if errors.Is(err, txn.ErrNoLock) {
				return nil
			}
			return err
		case txn.StatusRolledBack:
			err := r.DirectRollback(ctx, pid, h.keys, h.primary, l.StartTS)
			if errors.Is(err, txn.ErrNoLock) {
				return nil
			}
			return err
		}
		if !expired {
			return nil // live and undecided: its coordinator may yet commit
		}
		ppid, err := r.RouteKey(ctx, l.Primary)
		if err != nil {
			return err
		}
		keys := [][]byte{l.Primary}
		if h.primary && ppid == pid {
			keys = h.keys
		}
		err = r.DirectRollback(ctx, ppid, keys, true, l.StartTS)
		// Refused because the primary committed meanwhile. Over the wire
		// ErrAlreadyCommitted arrives as ErrAlreadyRolledBack (one result
		// class): either way the transaction is decided, so re-read it.
		if err != nil && !errors.Is(err, txn.ErrAlreadyCommitted) && !errors.Is(err, txn.ErrAlreadyRolledBack) {
			return err
		}
	}
	return fmt.Errorf("cluster: partition %d: transaction %d is still undecided after a rollback of its primary",
		pid, l.StartTS)
}

// resolveExpiredTimeout bounds one pass of a leader over a partition's
// expired locks.
const resolveExpiredTimeout = 10 * time.Second

// resolveExpired finishes pid's expired locks. Run from the closer's tick
// on the partition's leader: readers resolve only the locks they run into,
// and a partition nobody reads would otherwise keep a crashed
// coordinator's locks -- and with them its published L, every Node.Write
// to the locked rows, and the cluster's GC -- for good.
func (n *Node) resolveExpired(ctx context.Context, pid uint32) error {
	r := &TxnRouter{Node: n, PD: n.pd.Load()}
	now := uint64(time.Now().UnixMilli())
	var first error
	for _, h := range n.heldTransactions(pid) {
		if !h.lock.Expired(now) {
			continue
		}
		if err := resolveDirectLocks(ctx, r, pid, h, true); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// hasExpiredLocks reports whether pid holds a lock past its TTL.
func (n *Node) hasExpiredLocks(pid uint32) bool {
	now := uint64(time.Now().UnixMilli())
	return slices.ContainsFunc(n.HeldLocks(pid), func(h HeldLock) bool { return h.Lock.Expired(now) })
}

// idleTracker remembers, per partition, the applied index the closer last
// saw and when it first saw it. Not safe for concurrent use.
//
// Idle is judged by the clock, not by counting ticks. A tick handled late
// is followed at once by the one the ticker kept meanwhile, and the two
// look at the index a moment apart: a partition taking a write every 10ms
// can show none in that moment, and was closed for it.
type idleTracker struct {
	// idle is how long an index must stand to count: the interval, less a
	// tenth for the lateness with which ticks are handled, or an idle
	// partition would be closed every other interval.
	idle time.Duration
	at   map[uint32]idleMark
}

type idleMark struct {
	index uint64
	since time.Time
}

func newIdleTracker(every time.Duration) *idleTracker {
	return &idleTracker{idle: every - every/10, at: map[uint32]idleMark{}}
}

// still records that pid is at index at now, and reports whether it has
// stood there, applying nothing, for an interval.
func (t *idleTracker) still(pid uint32, index uint64, now time.Time) bool {
	m, known := t.at[pid]
	if !known || m.index != index {
		t.at[pid] = idleMark{index: index, since: now}
		return false
	}
	return now.Sub(m.since) >= t.idle
}

// set records pid at index since then: its own close, applied.
func (t *idleTracker) set(pid uint32, index uint64, since time.Time) {
	t.at[pid] = idleMark{index: index, since: since}
}

// keep forgets the partitions not in live.
func (t *idleTracker) keep(live map[uint32]bool) {
	for pid := range t.at {
		if !live[pid] {
			delete(t.at, pid)
		}
	}
}

// runCloser proposes a close, every `every`, for each partition this node
// leads that applied nothing since the previous tick.
//
// "Applied nothing" is the applied index not having moved for one
// interval, by the clock (see idleTracker). A close is itself an applied
// entry, so the index is re-read after proposing and the next tick
// compares against that. When nothing else applied meanwhile, it is
// dated from when the proposing tick read the index, so that an idle
// partition gets a close every interval however long the close took; a
// partition taking writes gets none. The first tick for a partition only
// records its index.
//
// Each proposal runs in its own goroutine, bounded by `every`, so a
// leader that lost quorum on one partition cannot delay the others'
// closes; a partition whose previous close is still in flight is skipped
// rather than stacked. Sealed partitions are skipped: a donor awaiting
// retirement has no time left to advance.
//
// The tick also finishes the expired locks of each led partition; see
// resolveExpired. It is the same partitions, on the same condition, and
// what both keep moving is published L.
//
// Leader-only, like RunGC: only the leader can propose, a new leader
// picks up on its next tick, and a close proposed to a stale leader is
// refused by raft. Not started on an unmanaged store (no timestamps to
// advance) or for a negative interval.
func (n *Node) runCloser(stop <-chan struct{}, every time.Duration) {
	if every < 0 || !n.data.Managed() {
		return
	}
	if every == 0 {
		every = defaultCloseInterval
	}
	n.loops.Add(1)
	go func() {
		defer n.loops.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		var mu sync.Mutex // guards seen, inflight and resolving
		resolving := map[uint32]bool{}
		// What a resolution waits for ends with the node.
		rctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resolve := func(pid uint32) {
			mu.Lock()
			busy := resolving[pid]
			resolving[pid] = true
			mu.Unlock()
			if busy {
				return
			}
			n.loops.Add(1)
			go func() {
				defer n.loops.Done()
				ctx, cancel := context.WithTimeout(rctx, resolveExpiredTimeout)
				defer cancel()
				if err := n.resolveExpired(ctx, pid); err != nil && rctx.Err() == nil {
					log.Printf("cluster: node %d: resolve partition %d's expired locks: %v", n.cfg.NodeID, pid, err)
				}
				mu.Lock()
				delete(resolving, pid)
				mu.Unlock()
			}()
		}
		seen := newIdleTracker(every)
		inflight := map[uint32]bool{}
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			// A multi-partition node with no PD link has no timestamp that
			// orders across partitions: proposing would fail for every led
			// partition, every tick, until the link is up.
			if !n.hasTimestampSource() {
				continue
			}
			pids := n.Partitions()
			live := make(map[uint32]bool, len(pids))
			// What each idle partition was at, and when that was read, for
			// its close's bookkeeping.
			type mark struct {
				index uint64
				read  time.Time
			}
			at := map[uint32]mark{}
			var idle []uint32
			for _, pid := range pids {
				live[pid] = true
				if n.IsLeader(pid) && n.hasExpiredLocks(pid) {
					resolve(pid)
				}
				read := time.Now()
				idx, err := n.AppliedIndex(pid)
				if err != nil {
					continue
				}
				mu.Lock()
				still := seen.still(pid, idx, read)
				busy := inflight[pid]
				mu.Unlock()
				if !still || busy || !n.IsLeader(pid) {
					continue
				}
				if _, sealed, err := n.sealIndex(pid); err != nil || sealed {
					continue
				}
				idle = append(idle, pid)
				at[pid] = mark{idx, read}
				if f := n.closeDecided.Load(); f != nil {
					(*f)(pid, read)
				}
			}
			// One timestamp for every idle partition's close: a close
			// needs only a time above that partition's L, and one PD
			// round trip per partition per tick is a load that grows with
			// the partition count. A stale verdict allocates afresh.
			var ts uint64
			if len(idle) > 0 {
				ctx, cancel := context.WithTimeout(context.Background(), every)
				var err error
				ts, err = n.commitTS(ctx, idle[0])
				cancel()
				if err != nil {
					if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
						log.Printf("cluster: node %d: close: timestamp: %v", n.cfg.NodeID, err)
					}
					idle = nil
				}
			}
			for _, pid := range idle {
				mu.Lock()
				inflight[pid] = true
				mu.Unlock()
				n.loops.Add(1)
				go func(pid uint32, m mark) {
					defer n.loops.Done()
					time.Sleep(time.Duration(n.closeDelay.Load()))
					ctx, cancel := context.WithTimeout(context.Background(), every)
					err := n.proposeClose(ctx, pid, ts)
					cancel()
					// A deadline or a stopping group is a leader without
					// quorum or a node shutting down: expected, and one
					// line per partition per interval would drown the log.
					if err != nil && !errors.Is(err, context.DeadlineExceeded) &&
						!errors.Is(err, context.Canceled) && !errors.Is(err, raftx.ErrStopped) {
						log.Printf("cluster: node %d: close partition %d: %v", n.cfg.NodeID, pid, err)
					}
					after, aerr := n.AppliedIndex(pid)
					mu.Lock()
					if err == nil && aerr == nil {
						// The partition was idle from that read on if only
						// the close applied since: dated from when the
						// close finished, any close slower than the
						// tracker's slack would skip the next tick, and
						// an idle partition be closed every other interval.
						since := time.Now()
						if after == m.index+1 {
							since = m.read
						}
						seen.set(pid, after, since)
					}
					delete(inflight, pid)
					mu.Unlock()
				}(pid, at[pid])
			}
			// Forget partitions this node no longer hosts.
			mu.Lock()
			seen.keep(live)
			mu.Unlock()
		}
	}()
}

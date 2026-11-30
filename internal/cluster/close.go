package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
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
	return n.proposeFreshFrom(ctx, pid, first, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Close{
			Close: &rpc.CloseCommand{StoreTs: ts},
		}})
	})
}

// Settle returns once this replica's L for pid is at or above ts, so a
// read of pid at ts here is final: nothing stamped at or below ts can
// still apply. Without it a read at a fresh timestamp is not repeatable --
// another node's write, stamped just below it and still on its way through
// the log, is above L and lands after the read -- and a snapshot built at
// ts would miss a change the delta stream reports at or below ts, which a
// consumer of "snapshot + every change after it" then never applies.
//
// When L is already past, it costs nothing. Otherwise it proposes a close
// from this node (raft forwards a follower's proposal; one dropped for
// want of a leader is retried until ctx ends): its timestamp is
// minted after ts, and ProposeWait returns once THIS replica has applied
// it. A sealed partition refuses the close but still moves L (see
// applyClose), so L is checked rather than the verdict.
func (n *Node) Settle(ctx context.Context, pid uint32, ts uint64) error {
	if !n.data.Managed() {
		return nil
	}
	if l, err := n.NewestAppliedTS(pid); err != nil || l >= ts {
		return err
	}
	// Through drops: a partition a split created a moment ago, or one
	// mid-election, has no leader to forward to yet, and a rebuild is
	// worth waiting for one.
	perr := n.proposeThroughDrops(ctx, pid, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Close{
			Close: &rpc.CloseCommand{StoreTs: ts},
		}})
	})
	l, err := n.NewestAppliedTS(pid)
	switch {
	case err != nil:
		return err
	case l >= ts:
		return nil
	case perr != nil:
		return fmt.Errorf("cluster: partition %d: settle through %d (L %d): %w", pid, ts, l, perr)
	default:
		return fmt.Errorf("cluster: partition %d: L is %d after a close, below %d: the timestamp source is behind the read", pid, l, ts)
	}
}

// runCloser proposes a close, every `every`, for each partition this node
// leads that applied nothing since the previous tick.
//
// "Applied nothing" is the applied index not having moved across one
// interval. A close is itself an applied entry, so the index is re-read
// after proposing and that is what the next tick compares against: an
// idle partition gets a close every interval, a partition taking writes
// gets none. The first tick for a partition only records its index.
//
// Each proposal runs in its own goroutine, bounded by `every`, so a
// leader that lost quorum on one partition cannot delay the others'
// closes; a partition whose previous close is still in flight is skipped
// rather than stacked. Sealed partitions are skipped: a donor awaiting
// retirement has no time left to advance.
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
		var mu sync.Mutex // guards seen and inflight
		seen := map[uint32]uint64{}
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
			var idle []uint32
			for _, pid := range pids {
				live[pid] = true
				idx, err := n.AppliedIndex(pid)
				if err != nil {
					continue
				}
				mu.Lock()
				prev, known := seen[pid]
				seen[pid] = idx
				busy := inflight[pid]
				mu.Unlock()
				if !known || idx != prev || busy || !n.IsLeader(pid) {
					continue
				}
				if _, sealed, err := n.sealIndex(pid); err != nil || sealed {
					continue
				}
				idle = append(idle, pid)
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
				go func(pid uint32) {
					defer n.loops.Done()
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
						seen[pid] = after
					}
					delete(inflight, pid)
					mu.Unlock()
				}(pid)
			}
			// Forget partitions this node no longer hosts.
			mu.Lock()
			for pid := range seen {
				if !live[pid] {
					delete(seen, pid)
				}
			}
			mu.Unlock()
		}
	}()
}

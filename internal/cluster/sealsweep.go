package cluster

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"triegraph/internal/raftx"
)

// DefaultSealTimeout is Config.SealTimeout's default. A merge's seal and
// its merge entry are proposed back to back and the acceptor's wait for its
// donor copy is bounded by mergeDonorWait (30s), so a seal two minutes old
// with its donor still holding its range is one whose merge is not coming.
const DefaultSealTimeout = 2 * time.Minute

// sealSweepProposalWait bounds one recovery (an abort, then an unseal).
const sealSweepProposalWait = 10 * time.Second

// sealSweepLogEvery is how often a seal whose recovery keeps failing for an
// unexpected reason is logged.
const sealSweepLogEvery = time.Minute

// runSealSweeper recovers seals whose merge never applied -- the proposer
// died after sealing, or its own recovery (Merge's) failed. On each tick,
// for every partition this node leads that is sealed and still holds its
// range record (a donor that has been absorbed has none, and retires
// instead), once the seal has been seen for `timeout` it aborts the merge
// in the acceptor's log and, if that is accepted, unseals the donor. See
// recoverSeal for why the order makes it safe to race a late merge.
//
// The age is measured from when THIS node first saw the seal while
// leading, not from the seal's timestamp: the decision to propose is the
// proposer's, not the state machine's, and nothing at apply depends on it.
// A leader change restarts the clock, which delays recovery by at most one
// timeout; it never hastens it.
//
// Leader-only and concurrent per partition, as runCloser: each recovery
// runs in its own goroutine under its own deadline, and a partition whose
// recovery is still in flight is skipped rather than stacked. A sweeper on
// a stale leader is harmless: its proposals are refused or idempotent.
//
// Recovery proposes through this node's own groups, so it needs the
// acceptor's group here (or this node's attested tombstone for it). A
// donor leader that does not host its acceptor logs that once per seal
// and keeps waiting: recovery resumes when the scheduler colocates the
// two or moves the donor's leadership to a node that hosts both. This
// sweeper does not transfer leadership itself.
//
// Off for a negative timeout.
func (n *Node) runSealSweeper(stop <-chan struct{}, timeout time.Duration) {
	if timeout < 0 {
		return
	}
	if timeout == 0 {
		timeout = DefaultSealTimeout
	}
	every := min(max(timeout/4, 10*time.Millisecond), 5*time.Second)
	type sealID struct {
		pid   uint32
		index uint64
	}
	n.loops.Add(1)
	go func() {
		defer n.loops.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		var mu sync.Mutex // guards inflight and unhosted
		inflight := map[uint32]bool{}
		unhosted := map[sealID]bool{} // seals whose unhosted acceptor was logged
		seen := map[sealID]time.Time{}
		warned := map[sealID]bool{}
		lastLog := map[sealID]time.Time{} // the last unexpected failure logged, per seal
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			now := time.Now()
			live := map[sealID]bool{}
			for _, pid := range n.Partitions() {
				if !n.IsLeader(pid) {
					continue
				}
				idx, acceptor, sealed, err := n.sealRecord(pid)
				if err != nil || !sealed {
					continue
				}
				if has, err := n.hasRangeRecord(pid); err != nil || !has {
					continue
				}
				id := sealID{pid, idx}
				live[id] = true
				first, known := seen[id]
				if !known {
					seen[id] = now
					continue
				}
				if now.Sub(first) < timeout {
					continue
				}
				if acceptor == 0 {
					// Written before seals named their acceptor: there is
					// no log in which to decide its abort, so it is left
					// sealed rather than guessed at.
					if !warned[id] {
						warned[id] = true
						log.Printf("cluster: node %d: partition %d has been sealed at %d for %s with no "+
							"recorded acceptor; it cannot be recovered automatically", n.cfg.NodeID, pid, idx, now.Sub(first))
					}
					continue
				}
				mu.Lock()
				busy := inflight[pid]
				inflight[pid] = true
				mu.Unlock()
				if busy {
					continue
				}
				n.loops.Add(1)
				go func(pid, acceptor uint32, idx uint64) {
					defer n.loops.Done()
					defer func() {
						mu.Lock()
						delete(inflight, pid)
						mu.Unlock()
					}()
					ctx, cancel := context.WithTimeout(context.Background(), sealSweepProposalWait)
					err := n.recoverSeal(ctx, acceptor, pid, idx)
					cancel()
					switch {
					case err == nil:
						log.Printf("cluster: node %d: partition %d: stranded seal at %d recovered "+
							"(merge into %d aborted, donor unsealed)", n.cfg.NodeID, pid, idx, acceptor)
					case errors.Is(err, ErrAlreadyMerged):
						// The merge won the race: the donor retires.
					case errors.Is(err, ErrNotHosted):
						mu.Lock()
						first := !unhosted[sealID{pid, idx}]
						unhosted[sealID{pid, idx}] = true
						mu.Unlock()
						switch {
						case !first:
						case errors.Is(err, errAcceptorRetiredUnattested):
							log.Printf("cluster: node %d: partition %d: seal at %d is for acceptor %d, which "+
								"is retired; this node's tombstone does not attest it applied that log through "+
								"its seal, so another replica whose tombstone does must recover the donor",
								n.cfg.NodeID, pid, idx, acceptor)
						default:
							log.Printf("cluster: node %d: partition %d: seal at %d is for acceptor %d, which "+
								"this node does not host; waiting for the two to be colocated: %v",
								n.cfg.NodeID, pid, idx, acceptor, err)
						}
					case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled),
						errors.Is(err, raftx.ErrStopped):
						// No quorum, or shutting down: the next tick retries.
					default:
						// Every tick past the timeout would repeat it:
						// once a minute per seal is enough to be seen.
						mu.Lock()
						id := sealID{pid, idx}
						quiet := time.Since(lastLog[id]) < sealSweepLogEvery
						if !quiet {
							lastLog[id] = time.Now()
						}
						mu.Unlock()
						if !quiet {
							log.Printf("cluster: node %d: partition %d: recover seal at %d (acceptor %d): %v",
								n.cfg.NodeID, pid, idx, acceptor, err)
						}
					}
				}(pid, acceptor, idx)
			}
			mu.Lock()
			for id := range seen {
				if !live[id] {
					delete(seen, id)
					delete(warned, id)
					delete(unhosted, id)
					delete(lastLog, id)
				}
			}
			mu.Unlock()
		}
	}()
}

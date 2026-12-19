package cluster

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/hlc"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// applyGC runs txn.GC on this replica's copy at the safe point the
// command names. Every replica applies the same command at the same log
// index, so they reclaim the same versions and stay identical.
func (n *Node) applyGC(pid uint32, index uint64, c *rpc.GCCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetCommitTs()); err != nil {
		return err
	}
	if c.GetPid() != pid {
		return raftx.Reject(fmt.Errorf(
			"cluster: gc for partition %d applied to partition %d", c.GetPid(), pid))
	}
	ops, err := n.data.Simulate(func(x *kv.Txn) error {
		_, err := txn.GC(x, pid, c.GetSafePoint())
		return err
	})
	if err != nil {
		return fmt.Errorf("cluster: partition %d: gc at %d: %w", pid, index, err)
	}
	return n.landApplied(pid, index, c.GetCommitTs(), ops)
}

// ProposeGC replicates a GC of pid at safePoint. Only the leader can
// propose; a follower gets raft's error.
func (n *Node) ProposeGC(ctx context.Context, pid uint32, safePoint uint64) error {
	// Idempotent: a second GC at one safe point finds nothing to drop.
	return n.proposeWith(ctx, pid, proposeOpts{idempotent: true}, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Gc{
			Gc: &rpc.GCCommand{Pid: pid, SafePoint: safePoint, CommitTs: ts},
		}})
	})
}

// GCSafePoint is the safe point txn.GC has advanced to in pid on this
// replica. Zero means GC has never run.
func (n *Node) GCSafePoint(pid uint32) (uint64, error) {
	var out uint64
	err := n.Read(pid, func(x *kv.Txn) error {
		var err error
		out, err = txn.SafePoint(x, pid)
		return err
	})
	return out, err
}

// RunGC proposes a GC of every partition this node leads, every
// `every`, at a safe point `horizon` behind the wall clock.
//
// The horizon is the promise made to READERS: a snapshot read older than it
// is refused with txn.ErrSnapshotTooOld rather than answered wrongly, so it
// should be far above any read a client is expected to hold. Minutes, not
// seconds.
//
// It is not a promise about LOCKS. A commit or rollback record is also its
// transaction's decision, which every lock the transaction holds, on
// whatever partition, is resolved from; and a partition can keep a lock
// past any horizon, by having no leader to resolve it. So no round runs
// until every partition is seen to hold none from below the safe point;
// see decisionsSettled.
//
// Leader-only, because only the leader can propose. A follower that
// becomes leader picks up on its next tick; a leader that steps down
// stops. GC that lands on a stale leader is harmless: it is a proposal,
// and raft refuses it.
func (n *Node) RunGC(stop <-chan struct{}, every, horizon time.Duration) {
	if every <= 0 {
		every = 5 * time.Minute
	}
	if horizon < time.Minute {
		// A read any client might hold. Clamped rather than refused so a misconfiguration
		// degrades to slower reclamation, not to data loss.
		horizon = time.Minute
	}
	n.loops.Add(1)
	go func() {
		defer n.loops.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			// Copy files are swept on the same tick, leader or not: a
			// follower's staged copies are what most often go stale.
			n.sweepCopies(time.Now())
			n.gcRound(hlc.Encode(time.Now().Add(-horizon).UnixMilli(), 0), every)
		}
	}()
}

// gcRound proposes one GC at safe of every partition this node leads, if
// no lock anywhere could still need a decision it would drop. each bounds
// every step of it.
func (n *Node) gcRound(safe uint64, each time.Duration) {
	var led []uint32
	for _, pid := range n.Partitions() {
		if n.IsLeader(pid) {
			led = append(led, pid)
		}
	}
	if len(led) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(n.stopped, each)
	err := n.decisionsSettled(ctx, safe)
	cancel()
	if err != nil {
		log.Printf("cluster: node %d: no gc this round: a transaction's lock may still need a decision: %v",
			n.cfg.NodeID, err)
		return
	}
	for _, pid := range led {
		ctx, cancel := context.WithTimeout(n.stopped, each)
		if err := n.ProposeGC(ctx, pid, safe); err != nil {
			log.Printf("cluster: node %d: gc partition %d: %v", n.cfg.NodeID, pid, err)
		}
		cancel()
	}
}

// decisionsSettled returns nil once no direct lock, on any partition of
// the cluster, can need a decision recorded at or below safe.
//
// Nothing local can show that: a decision is recorded on the primary's
// partition, and the locks that need it are on others. What shows it is
// every partition SETTLED at safe (see Settle): its published closed
// timestamp is then at or above safe, so every lock it holds belongs to a
// transaction that started, and so was or will be decided, above safe. A
// lock still to arrive is no exception: its transaction commits after its
// prewrite has applied, above that closed timestamp, and one rolled back
// before needs no record to say so.
//
// Asked at a timestamp minted now, which is above safe: a settled read of
// each partition's range record. The ranges have to be the directory's and
// to cover every id between them, or there is a partition -- a split's
// child PD has not heard of -- that nobody asked. Anything short of that
// is an error, and the caller keeps every record. That includes one
// partition out of reach: reclaiming waits for the whole cluster, which
// costs disk, where guessing would cost a committed write.
//
// An unmanaged store holds no direct locks.
func (n *Node) decisionsSettled(ctx context.Context, safe uint64) error {
	if !n.data.Managed() {
		return nil
	}
	hosted := n.Partitions()
	if len(hosted) == 0 {
		return nil
	}
	now, err := n.commitTS(ctx, hosted[0])
	if err != nil {
		return err
	}
	if now < safe {
		return fmt.Errorf("cluster: the timestamp source is at %d, behind the safe point %d", now, safe)
	}
	var ranges []kv.VIDRange
	pc := n.pd.Load()
	if pc == nil {
		// No directory: only what this node hosts is known.
		for _, pid := range hosted {
			r, err := n.settledRange(ctx, pid, now)
			if err != nil {
				return err
			}
			ranges = append(ranges, r)
		}
		return covered(ranges)
	}
	dir, err := pc.Directory(ctx)
	if err != nil {
		return err
	}
	for pid, meta := range dir.Partitions {
		var r kv.VIDRange
		if n.Hosts(pid) && !n.RemovedFrom(pid) {
			r, err = n.settledRange(ctx, pid, now)
		} else {
			r, err = n.remoteSettledRange(ctx, pc, pid, now)
		}
		if err != nil {
			return err
		}
		if r != meta.Range {
			pc.InvalidateDirectory()
			return fmt.Errorf("cluster: partition %d holds [%d,%d), the directory says [%d,%d)",
				pid, r.Lo, r.Hi, meta.Range.Lo, meta.Range.Hi)
		}
		ranges = append(ranges, r)
	}
	return covered(ranges)
}

// settledRange settles a hosted partition at ts and reads its range.
func (n *Node) settledRange(ctx context.Context, pid uint32, ts uint64) (kv.VIDRange, error) {
	if err := n.Settle(ctx, pid, ts); err != nil {
		return kv.VIDRange{}, err
	}
	return n.Range(pid)
}

// remoteSettledRange is settledRange of a partition hosted elsewhere, by
// the node serving it, which settles a read at its timestamp.
func (n *Node) remoteSettledRange(ctx context.Context, pc *pd.Client, pid uint32, ts uint64) (kv.VIDRange, error) {
	r := kv.FullRange() // a partition with no record: the cluster's only one
	err := (&TxnRouter{Node: n, PD: pc}).forward(ctx, pid, func(ctx context.Context, p *rpc.Peer) (bool, error) {
		resp, err := p.Expansion().ReadRows(ctx, &rpc.ReadRowsRequest{
			Pid: pid, ReadTs: ts, Keys: [][]byte{kv.PartitionRangeKey(pid)}})
		if err != nil {
			return true, err
		}
		for _, row := range resp.GetRows() {
			v := row.GetValue()
			if len(v) < 16 {
				return false, fmt.Errorf("cluster: partition %d range record is %d bytes", pid, len(v))
			}
			r = kv.VIDRange{Lo: binary.BigEndian.Uint64(v), Hi: binary.BigEndian.Uint64(v[8:])}
		}
		return false, nil
	})
	return r, err
}

// covered reports, as an error, an id no range holds.
func covered(ranges []kv.VIDRange) error {
	slices.SortFunc(ranges, func(a, b kv.VIDRange) int { return cmp.Compare(a.Lo, b.Lo) })
	var next uint64
	for _, r := range ranges {
		if r.Empty() {
			continue
		}
		if r.Lo > next {
			return fmt.Errorf("cluster: no known partition holds vertex %d", next)
		}
		next = max(next, r.Hi)
	}
	if next != kv.FullRange().Hi {
		return fmt.Errorf("cluster: no known partition holds vertex %d", next)
	}
	return nil
}

// DecisionsSettledForTest exposes decisionsSettled to the cluster test
// package, which is outside this one. TEST-ONLY.
func (n *Node) DecisionsSettledForTest(ctx context.Context, safe uint64) error {
	return n.decisionsSettled(ctx, safe)
}

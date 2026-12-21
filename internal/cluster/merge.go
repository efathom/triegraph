package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"time"

	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// ErrNotAdjacent means the two partitions' ranges do not abut.
var ErrNotAdjacent = errors.New("cluster: partitions are not adjacent")

// Merge absorbs `from` into `into`. The two ranges must abut.
//
// The command replicates in the ACCEPTOR's log, so the acceptor's replicas
// agree on when the absorbed rows appeared.
//
// A failure after the seal is recovered (recoverSeal) with MergeAbort and
// Unseal commands, and the seal now names its acceptor. Every replica must
// run a binary that knows them: an older one fails to decode the new
// commands and ignores SealCommand.acceptor, so no mixed-version rolling
// upgrade across this change.
func (n *Node) Merge(ctx context.Context, into, from uint32) error {
	if into == from {
		return fmt.Errorf("%w: cannot merge partition %d into itself", ErrBadSplit, into)
	}
	if _, err := n.group(into); err != nil {
		return err
	}
	if _, err := n.group(from); err != nil {
		return fmt.Errorf("cluster: donor partition %d: %w", from, err)
	}
	a, err := n.Range(into)
	if err != nil {
		return err
	}
	b, err := n.Range(from)
	if err != nil {
		return err
	}
	// Merging across a gap would produce a partition claiming ids it does
	// not hold. Coverage would still pass, and every read of the gap would
	// return nothing instead of failing.
	if !a.Adjacent(b) {
		return fmt.Errorf("%w: %d holds [%d,%d), %d holds [%d,%d)",
			ErrNotAdjacent, into, a.Lo, a.Hi, from, b.Lo, b.Hi)
	}
	// An acceptor that is itself sealed is someone else's donor: rows
	// absorbed into it now would be lost when it is retired.
	if err := n.requireUnsealed(into); err != nil {
		return err
	}
	// Before sealing the donor: a refusal here must leave it writable, and
	// this is the ONLY place the clash is judged. Apply reads no local
	// catalog (replicas' catalogs can differ), so it must not decide.
	conflicts, err := catalog.Conflicts(n.data, from, into)
	if err != nil {
		return err
	}
	if len(conflicts) > 0 {
		return fmt.Errorf("%w: merging %d into %d: %s", ErrCatalogClash, from, into, conflicts[0])
	}
	names, err := n.catalogNames(from)
	if err != nil {
		return err
	}
	// From here until the merge applies, this node must not allocate an id
	// the donor's rows already use on the acceptor.
	entries := make([]catalog.Entry, 0, len(names))
	for _, nm := range names {
		entries = append(entries, catalog.Entry{NS: uint8(nm.GetNs()), ID: uint16(nm.GetId())})
	}
	acc, err := catalog.Open(n.data, into)
	if err != nil {
		return err
	}
	acc.Reserve(entries)
	// Seal the donor FIRST, in the donor's own log. Every acceptor replica
	// then copies the donor as of that point and not as of whatever its
	// local donor copy happened to have applied -- see MergeCommand.
	sealIndex, err := n.seal(ctx, from, into)
	if err != nil {
		return err
	}
	if n.afterSealHook != nil {
		n.afterSealHook()
	}
	merr := n.proposeFresh(ctx, into, func(ts uint64) ([]byte, error) {
		return encodeMerge(from, sealIndex, ts, names)
	})
	if merr == nil {
		return nil
	}
	// The donor is sealed and the merge did not (visibly) apply: rejected
	// at apply, or its outcome unknown to us (a deadline, a lost leader).
	// Left alone, the donor's range would refuse writes forever. Recovery
	// is safe whichever it was -- the abort is ordered against the merge in
	// the acceptor's log -- and it gets its own context, because the
	// caller's may be exactly what just ran out.
	rctx, cancel := context.WithTimeout(context.Background(), sealRecoveryWait)
	defer cancel()
	rerr := n.recoverSeal(rctx, into, from, sealIndex)
	switch {
	case rerr == nil:
		return merr
	case errors.Is(rerr, ErrAlreadyMerged):
		// The acceptor's log says the merge applied: merr was this
		// proposer's view (it stopped waiting), not the log's verdict.
		return nil
	default:
		log.Printf("cluster: node %d: merge %d into %d failed after sealing at %d (%v); "+
			"recovery failed too, the seal sweeper will retry: %v", n.cfg.NodeID, from, into, sealIndex, merr, rerr)
		return fmt.Errorf("%w (donor %d left sealed at %d for the sweeper: %v)", merr, from, sealIndex, rerr)
	}
}

// sealRecoveryWait bounds Merge's own abort-and-unseal after a merge that
// failed past its seal. Two proposals; generous, because giving up only
// hands the seal to the sweeper.
const sealRecoveryWait = 30 * time.Second

// ErrMergeAborted is the acceptor's verdict on a merge whose abort its log
// applied first: the merge moves nothing, and the donor is (or will be)
// unsealed.
var ErrMergeAborted = errors.New("cluster: the merge was aborted in the acceptor's log")

// ErrAlreadyMerged is the acceptor's verdict on an abort of a merge its
// log has already applied: the donor's rows have moved, so it must stay
// sealed and retire, never be unsealed.
var ErrAlreadyMerged = errors.New("cluster: the merge has already applied in the acceptor's log")

// ErrNotSealedAt is the donor's verdict on an unseal naming a seal it does
// not hold: unsealed already, or sealed again since, for another merge.
var ErrNotSealedAt = errors.New("cluster: partition is not sealed at that index")

// recoverSeal undoes the seal of `from` at sealIndex for a merge into
// `into` that has not applied: the abort first, in the ACCEPTOR's log,
// and only once it is accepted the unseal, in the donor's.
//
// The order is the safety argument. applyMerge runs in the acceptor's log
// too, so the abort and any late merge entry are ordered there, the same
// on every replica: one of them applies and the other is rejected.
// Unsealing first would let a merge still in flight copy a donor that had
// taken writes after its seal -- the very divergence the seal exists to
// prevent.
//
// Idempotent and safe to race: two sweepers, or a sweeper and Merge's own
// recovery, both get their abort accepted (a repeat is a no-op) and one of
// their unseals; the other's finds the seal gone, which is success here.
// ErrAlreadyMerged means the merge won and nothing must be undone.
//
// The acceptor may be gone: merged away itself and retired, with no log
// left to abort in. Then the unseal is proposed directly, but only if this
// node's own tombstone for the acceptor attests that it applied the
// acceptor's log through the acceptor's seal (see retiredThroughSeal) and
// the donor still holds its range record here. That is enough: every
// entry before the acceptor's seal applied here, and a merge of the donor
// among them would have deleted the donor's range record here; every
// entry after it is rejected, on every replica, because the acceptor is
// sealed. The acceptor's log is the same on every replica, so the merge
// did not happen anywhere and never can. PD's view of what has retired is
// NOT enough: a node behind on the acceptor's log may still hold a
// committed, unapplied merge of the donor.
func (n *Node) recoverSeal(ctx context.Context, into, from uint32, sealIndex uint64) error {
	if err := n.abortMerge(ctx, into, from, sealIndex); errors.Is(err, ErrNotHosted) {
		gone, gerr := n.acceptorRetiredWithoutMerging(into, from)
		if gerr != nil {
			return gerr
		}
		if !gone {
			if retired, rerr := n.isRetired(into); rerr == nil && retired {
				return errAcceptorRetiredUnattested
			}
			return err
		}
		if _, logged := n.unsealLogged.LoadOrStore(sealKey{from, sealIndex}, struct{}{}); !logged {
			log.Printf("cluster: node %d: partition %d: acceptor %d retired without absorbing it; "+
				"unsealing (seal %d)", n.cfg.NodeID, from, into, sealIndex)
		}
	} else if err != nil {
		return err
	}
	err := n.unseal(ctx, from, sealIndex)
	if err == nil || errors.Is(err, ErrNotSealedAt) {
		n.unsealLogged.Delete(sealKey{from, sealIndex})
	}
	if errors.Is(err, ErrNotSealedAt) {
		return nil
	}
	return err
}

// sealKey names one seal: the donor and the index of its seal record.
type sealKey struct {
	pid uint32
	idx uint64
}

// errAcceptorRetiredUnattested is recoverSeal's answer when this node holds a
// tombstone for the acceptor that does not attest the acceptor's log was
// applied through its seal here (written before tombstones attested, or this
// node never hosted the acceptor). It wraps ErrNotHosted: there is no
// acceptor log here to abort in.
var errAcceptorRetiredUnattested = fmt.Errorf("%w: the acceptor is retired and this node's tombstone does not attest it", ErrNotHosted)

// acceptorRetiredWithoutMerging reports whether this node retired `into`
// after applying its log through its own seal, while `from` still holds its
// range record here. See recoverSeal for why that settles the merge.
func (n *Node) acceptorRetiredWithoutMerging(into, from uint32) (bool, error) {
	attested, err := n.retiredThroughSeal(into)
	if err != nil || !attested {
		return false, err
	}
	return n.hasRangeRecord(from)
}

// abortMerge proposes, in the acceptor's log, that the merge of `from`
// sealed at sealIndex will not happen.
func (n *Node) abortMerge(ctx context.Context, into, from uint32, sealIndex uint64) error {
	return n.proposeThroughDrops(ctx, into, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_MergeAbort{
			MergeAbort: &rpc.MergeAbortCommand{FromPid: from, SealIndex: sealIndex, StoreTs: ts},
		}})
	})
}

// unseal proposes, in pid's own log, that its seal at sealIndex is undone.
// Only after the merge was aborted: see recoverSeal.
func (n *Node) unseal(ctx context.Context, pid uint32, sealIndex uint64) error {
	return n.proposeThroughDrops(ctx, pid, func(ts uint64) ([]byte, error) {
		return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Unseal{
			Unseal: &rpc.UnsealCommand{SealIndex: sealIndex, StoreTs: ts},
		}})
	})
}

// proposeThroughDrops is proposeFresh retried while raft drops the
// proposal for want of a leader to forward it to. The partition may have
// none yet -- born by a split moments ago, or mid-election -- and this
// node is not necessarily its leader. That is transient, and a seal, an
// abort or an unseal is worth waiting for. Each attempt takes its own
// timestamp (proposeFresh), so a dropped proposal's stamp is never reused
// after other writes have passed it.
func (n *Node) proposeThroughDrops(ctx context.Context, pid uint32, encode func(ts uint64) ([]byte, error)) error {
	for {
		err := n.proposeFresh(ctx, pid, encode)
		if !errors.Is(err, raft.ErrProposalDropped) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: propose to partition %d: %w", pid, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// applyMergeAbort runs on every replica of the ACCEPTOR. It decides, in
// the log that also orders the merge itself, whether the merge of from_pid
// sealed at seal_index can still happen.
//
// Not fenced by the acceptor's own seal, unlike every other mutating
// command: a merge rejected BECAUSE its acceptor was sealed is precisely
// one that must be aborted, or its donor stays sealed for good. The
// outcome record is not a vid-keyed row, so a sealed acceptor's own merge
// copy is unaffected by it.
func (n *Node) applyMergeAbort(pid uint32, index uint64, c *rpc.MergeAbortCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	from, s := c.GetFromPid(), c.GetSealIndex()
	if from == pid || s == 0 {
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("cluster: partition %d: abort names no merge (donor %d, seal %d)", pid, from, s))
	}
	outcome, err := n.mergeOutcome(pid, from, s)
	if err != nil {
		return err
	}
	switch outcome {
	case kv.MergeOutcomeMerged:
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("%w: partition %d absorbed %d (seal %d)", ErrAlreadyMerged, pid, from, s))
	case kv.MergeOutcomeAborted:
		// A second sweeper, or Merge's own recovery racing one: accepted,
		// so that proposer goes on to the unseal too.
		return n.recordApplied(pid, index, c.GetStoreTs())
	}
	log.Printf("cluster: node %d: partition %d: merge of %d sealed at %d aborted", n.cfg.NodeID, pid, from, s)
	return n.landApplied(pid, index, c.GetStoreTs(), []kv.Op{
		{Key: kv.MergeOutcomeKey(pid, from, s), Val: []byte{kv.MergeOutcomeAborted}},
	})
}

// applyUnseal runs on every replica of the DONOR and clears its seal, if
// it is the seal the command names.
//
// It never consults the acceptor: that is another partition's log, applied
// at a different moment on each replica. The proposer had the abort
// ACCEPTED before proposing this (recoverSeal), and that is what makes it
// safe: the merge for this seal can no longer apply anywhere. The seal
// index fences everything else -- a seal for a later merge is left alone.
// The range-record check is a fence too: under that ordering the merge
// that would delete it can never apply, so it holds on every replica, and
// a donor that has been absorbed is never reopened.
func (n *Node) applyUnseal(pid uint32, index uint64, c *rpc.UnsealCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	idx, _, sealed, err := n.sealRecord(pid)
	if err != nil {
		return err
	}
	if !sealed || idx != c.GetSealIndex() {
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("%w: partition %d, unseal of %d (sealed=%v at %d)", ErrNotSealedAt, pid, c.GetSealIndex(), sealed, idx))
	}
	has, err := n.hasRangeRecord(pid)
	if err != nil {
		return err
	}
	if !has {
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("%w: partition %d has been merged away", ErrNotSealedAt, pid))
	}
	if err := n.landApplied(pid, index, c.GetStoreTs(), []kv.Op{
		{Key: kv.PartitionSealedKey(pid), Delete: true},
	}); err != nil {
		return err
	}
	log.Printf("cluster: node %d: partition %d unsealed (seal %d)", n.cfg.NodeID, pid, idx)
	return nil
}

// mergeOutcome reads acceptor's record of how the merge of `from` sealed
// at sealIndex ended: kv.MergeOutcomeMerged, kv.MergeOutcomeAborted, or 0
// for neither yet.
func (n *Node) mergeOutcome(acceptor, from uint32, sealIndex uint64) (byte, error) {
	var out byte
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.MergeOutcomeKey(acceptor, from, sealIndex))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(v) != 1 {
			return fmt.Errorf("cluster: partition %d merge outcome for %d@%d is %d bytes, want 1",
				acceptor, from, sealIndex, len(v))
		}
		out = v[0]
		return nil
	})
	return out, err
}

// SealForTest seals `from` for a merge into `into`, as Merge does, without
// proposing the merge: a merge whose proposer died after sealing.
//
// TEST-ONLY, like CommitTSForTest: the callers are in the external
// test/cluster package. Production code must never call it; a seal with no
// merge behind it strands the donor until the sweeper recovers it.
func (n *Node) SealForTest(ctx context.Context, into, from uint32) (uint64, error) {
	return n.seal(ctx, from, into)
}

// ProposeMergeForTest proposes the merge of `from` sealed at sealIndex into
// `into` and nothing else: no checks, and no recovery if it is rejected.
// With SealForTest, a merge arriving late. TEST-ONLY; see SealForTest.
func (n *Node) ProposeMergeForTest(ctx context.Context, into, from uint32, sealIndex uint64) error {
	names, err := n.catalogNames(from)
	if err != nil {
		return err
	}
	return n.proposeFresh(ctx, into, func(ts uint64) ([]byte, error) {
		return encodeMerge(from, sealIndex, ts, names)
	})
}

// ErrCatalogClash means the two partitions' catalogs give the same id
// different names. Rows hold ids, not names, so absorbing the donor's rows
// would make them read as whatever the acceptor calls that id: a property
// silently becoming another one. Merging them would need every moved row
// rewritten, which a merge does not do, so it is refused.
var ErrCatalogClash = errors.New("cluster: the partitions' catalogs name the same id differently")

// ErrSealed means the partition is closed to writes: it is being merged
// away. The text is what pd.IsStaleRoute keys on, so a client re-routes.
var ErrSealed = errors.New("cluster: partition is sealed for a merge; " +
	"the write is outside this partition's range now")

// seal closes a partition to writes for a merge into `acceptor` and
// returns the log index of the seal. Idempotent for the same acceptor: a
// partition already sealed for it returns the index it has. Sealed for a
// DIFFERENT acceptor it is refused: the seal names the one log in which
// its merge's abort is decided (see recoverSeal), so reusing it for
// another merge would let that merge apply while the named acceptor
// aborts it, and the donor be reopened after its rows had moved.
func (n *Node) seal(ctx context.Context, pid, acceptor uint32) (uint64, error) {
	if idx, sealed, err := n.sealedFor(pid, acceptor); err != nil || sealed {
		return idx, err
	}
	err := n.proposeThroughDrops(ctx, pid, func(ts uint64) ([]byte, error) {
		return encodeSeal(ts, acceptor)
	})
	// ErrSealed: another proposer's seal got in first. Whether it is ours
	// to share is judged below, from the record that won.
	if err != nil && !errors.Is(err, ErrSealed) {
		return 0, fmt.Errorf("cluster: seal partition %d: %w", pid, err)
	}
	idx, sealed, err := n.sealedFor(pid, acceptor)
	if err != nil {
		return 0, err
	}
	if !sealed {
		return 0, fmt.Errorf("cluster: partition %d: seal applied but not recorded", pid)
	}
	return idx, nil
}

// sealedFor reports pid's seal if it is for acceptor, and refuses one for
// anybody else.
func (n *Node) sealedFor(pid, acceptor uint32) (uint64, bool, error) {
	idx, acc, sealed, err := n.sealRecord(pid)
	if err != nil || !sealed {
		return 0, false, err
	}
	if acc != acceptor {
		return 0, false, fmt.Errorf("%w: partition %d is sealed at %d for a merge into %d, not %d",
			ErrSealed, pid, idx, acc, acceptor)
	}
	return idx, true, nil
}

// sealRecordLen is the seal record: big-endian index || acceptor. The
// record written before the acceptor was kept is the index alone, 8
// bytes, and reads as acceptor 0 -- unknown, so not recoverable.
const sealRecordLen = 12

// applySeal records the seal, its index and its acceptor. From here every
// write and transactional step on this partition is rejected -- replicated
// state, so every replica rejects the same entries.
//
// A partition already sealed is not sealed again. Overwriting would move
// the seal's index under a merge already carrying the old one, and change
// the acceptor its recovery is decided in.
func (n *Node) applySeal(pid uint32, index uint64, c *rpc.SealCommand) error {
	// Before everything: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	if idx, acc, sealed, err := n.sealRecord(pid); err != nil {
		return err
	} else if sealed {
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("%w: partition %d is already sealed at %d for %d", ErrSealed, pid, idx, acc))
	}
	// A merge moves every row of the donor, its locks included, and a
	// moved lock still names its row under the donor's key: a commit
	// re-routed to the acceptor would land the row where no reader looks.
	// So the donor is not sealed while it holds one, and Merge fails
	// before sealing, with nothing to recover. The index is derived from
	// the log, so every replica refuses alike.
	if held := n.locks.count(pid); held > 0 {
		return n.rejectTxn(pid, index, c.GetStoreTs(), fmt.Errorf(
			"%w: partition %d holds %d", ErrLocksHeld, pid, held))
	}
	var b [sealRecordLen]byte
	binary.BigEndian.PutUint64(b[:8], index)
	binary.BigEndian.PutUint32(b[8:], c.GetAcceptor())
	return n.landApplied(pid, index, c.GetStoreTs(), []kv.Op{
		{Key: kv.PartitionSealedKey(pid), Val: b[:]},
	})
}

// sealIndex reports whether the partition is sealed and at which index.
func (n *Node) sealIndex(pid uint32) (uint64, bool, error) {
	idx, _, sealed, err := n.sealRecord(pid)
	return idx, sealed, err
}

// sealRecord reads the partition's seal: its index, the acceptor it is
// for (0 if unrecorded), and whether there is one.
func (n *Node) sealRecord(pid uint32) (idx uint64, acceptor uint32, sealed bool, err error) {
	err = n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.PartitionSealedKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		switch len(v) {
		case sealRecordLen:
			acceptor = binary.BigEndian.Uint32(v[8:])
		case 8:
		default:
			return fmt.Errorf("cluster: partition %d seal record is %d bytes, want 8 or %d",
				pid, len(v), sealRecordLen)
		}
		idx, sealed = binary.BigEndian.Uint64(v[:8]), true
		return nil
	})
	return idx, acceptor, sealed, err
}

func (n *Node) requireUnsealed(pid uint32) error {
	if _, sealed, err := n.sealIndex(pid); err != nil {
		return err
	} else if sealed {
		return fmt.Errorf("%w: partition %d", ErrSealed, pid)
	}
	return nil
}

// donorWaitError is what an acceptor replica's group stops with when its
// own copy of the donor did not apply through the merge's seal in time
// (see applyMerge): this replica cannot apply the merge, and is rebuilt
// from a copy of the acceptor instead.
type donorWaitError struct {
	into, from uint32
	// seal is the donor's seal index, and at what the local donor had
	// applied when the wait ended.
	seal, at uint64
	wait     time.Duration
	err      error
}

func (e *donorWaitError) Error() string {
	return fmt.Sprintf("cluster: merge %d into %d: the local copy of the donor did not reach "+
		"its seal at %d within %s (at %d): %v", e.from, e.into, e.seal, e.wait, e.at, e.err)
}

func (e *donorWaitError) Unwrap() error { return e.err }

// donorGroup is the group of donor from that an acceptor replica waits on
// to reach seal, or nil when there is none to wait for: the donor was
// retired here, is not held here (no replica record, or a tombstone, on a
// node that keeps them: it will never start), holds no range record here,
// or has applied through seal already. A donor that is behind seal and
// not running yet is waited for until ctx ends.
func (n *Node) donorGroup(ctx context.Context, from uint32, seal uint64) (*raftx.Group, error) {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if g, err := n.group(from); err == nil {
			return g, nil
		}
		if retired, err := n.isRetired(from); err != nil || retired {
			return nil, err
		}
		if n.cfg.keepsRecords() {
			r, ok, err := n.replicaRecord(from)
			if err != nil || !ok || r.State == ReplicaTombstone {
				return nil, err
			}
		}
		if has, err := n.hasRangeRecord(from); err != nil || !has {
			return nil, err
		}
		if applied, err := n.readAppliedIndex(from); err != nil || applied >= seal {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("its group is not running: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

// DefaultDonorRetention is Config.DonorRetention's default: how long the
// donor's group, log and rows are KEPT on every replica after the merge,
// so a lagging acceptor replica can still catch its own donor copy up to
// the seal from the donor's peers.
const DefaultDonorRetention = 5 * time.Minute

// mergeDonorWait is how long an acceptor replica's apply loop waits for its
// LOCAL donor copy to reach the seal before giving up. It must be far
// SHORTER than DonorRetention: the wait races nothing while the donor's
// peers are still alive (retention), and blocking the apply loop for the
// whole retention -- as it once did, using donorRetention here -- froze the
// acceptor partition for minutes and, when the wait equalled retention,
// lost the race against the very peers it needed. A few-entry catch-up from
// a live donor leader is sub-second; 30s is generous slack for a loaded or
// -race run.
const mergeDonorWait = 30 * time.Second

func (n *Node) mergeDonorWait() time.Duration {
	if n.cfg.MergeDonorWait > 0 {
		return n.cfg.MergeDonorWait
	}
	return mergeDonorWait
}

func (n *Node) donorRetention() time.Duration {
	if n.cfg.DonorRetention > 0 {
		return n.cfg.DonorRetention
	}
	return DefaultDonorRetention
}

// applyMerge runs on every replica of the ACCEPTOR.
//
// The donor is sealed before the merge is proposed, and every acceptor
// replica waits for its OWN copy of the donor to apply through the seal
// before copying it (see MergeCommand.seal_index). That copy catches up
// from the donor's peers -- which is why the donor's group is NOT stopped
// here. A replica that applied this merge keeps its donor group, log and
// rows for DonorRetention, sealed and serving nothing but replication, so
// a replica that is behind still has peers to catch up from. Stopped and
// dropped at apply time, as it first was, the donor vanished the moment
// the fastest replicas applied the merge; a replica that reached the
// merge entry later found its donor copy with no peers left, waited for a
// seal that could never arrive, and stopped applying for good -- twenty-
// five minutes of a thirty-minute run, one replica of one partition.
//
// The wait is bounded (mergeDonorWait). A replica that cannot bring its
// donor up in that time has lost the donor's log -- its peers have retired
// it, or moved it on so that only a copy catches it up -- and cannot apply
// this merge from local state at all. It stops its group rather than copy
// a stale donor. PD replaces the stopped replica, or removes it and adds
// it back here from a copy of the acceptor, which carries the merged
// rows; dropping it retires the donor it was stuck on (leftoverDonor).
//
// As applySplit: a sequence of steps keyed on state, applied index last,
// so a SIGKILL anywhere replays to the same end. The donor's range record
// is the pivot: while it exists nothing has been absorbed; once it is gone
// the acceptor holds the rows.
func (n *Node) applyMerge(pid uint32, index uint64, c *rpc.MergeCommand) error {
	// Before everything, the wait for the donor's seal included: a stale
	// merge must not park the acceptor's apply loop for a copy it will not
	// make. See requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	from := c.GetFromPid()
	// Before the donor's record is even read: an abort that came first in
	// this log has decided it, and the donor may already be unsealed and
	// taking writes that this copy would then lose.
	if s := c.GetSealIndex(); s > 0 {
		outcome, err := n.mergeOutcome(pid, from, s)
		if err != nil {
			return err
		}
		if outcome == kv.MergeOutcomeAborted {
			return n.rejectTxn(pid, index, c.GetStoreTs(),
				fmt.Errorf("%w: merge of %d sealed at %d into %d", ErrMergeAborted, from, s, pid))
		}
	}
	// The local donor copy must have applied through the seal BEFORE its
	// range record is read: until then this replica's view of the donor
	// (its range, even whether it still exists) can differ from the
	// replica that proposed the merge -- a split of the donor applied
	// before the seal is the case -- and the merge would then decide
	// differently here. After the seal the donor applies nothing but
	// rejections, so every replica reads the same donor. Its group runs
	// from its own loop, so waiting on it from this one is safe; a donor
	// already retired here has nothing left to wait for. One that is not
	// running yet -- this node is starting, and started the acceptor
	// first -- is waited for if it has not applied through the seal: read
	// now, its range record would be a stale one.
	if s := c.GetSealIndex(); s > 0 && from != pid {
		wait := n.mergeDonorWait()
		wctx, cancel := context.WithTimeout(context.Background(), wait)
		dg, err := n.donorGroup(wctx, from, s)
		if err != nil && wctx.Err() == nil {
			cancel()
			return err // reading this store failed: not a wait run out
		}
		if err == nil && dg != nil {
			err = dg.WaitApplied(wctx, s)
		}
		cancel()
		if err != nil {
			// Stopped rather than waited out. A donor this far behind is
			// caught up by a copy, and that copy is built after the
			// leader applied the merge. It still holds the donor's rows,
			// but not its range record, which the merge deleted, so
			// applyMerge would take the donor for already absorbed,
			// absorb nothing, and silently diverge. A stopped acceptor
			// is reported, and PD rebuilds it from a copy of the
			// acceptor; dropping it here retires this donor with it
			// (dropRemoved, leftoverDonor).
			var at uint64
			if dg != nil {
				at = dg.AppliedIndex()
			}
			// Marked durably here, not read off the stopped group when it
			// is dropped: a restart may stop it before it reaches this
			// entry again.
			var confVer uint64
			if g, gerr := n.group(pid); gerr == nil {
				confVer = g.ConfVer()
			}
			if merr := n.markStuck(pid, from, confVer); merr != nil {
				log.Printf("cluster: node %d: partition %d: mark donor %d left behind: %v", n.cfg.NodeID, pid, from, merr)
			}
			return &donorWaitError{into: pid, from: from, seal: s, wait: wait, at: at, err: err}
		}
	}
	reportMerge := false
	donorHasRecord, err := n.hasRangeRecord(from)
	if err != nil {
		return err
	}
	if donorHasRecord {
		// A sealed acceptor is a donor elsewhere; absorbing into it is
		// rejected as a verdict, on every replica alike.
		if err := n.requireUnsealed(pid); err != nil {
			return n.rejectTxn(pid, index, c.GetStoreTs(), err)
		}
		a, err := n.Range(pid)
		if err != nil {
			return err
		}
		b, err := n.Range(from)
		if err != nil {
			return err
		}
		if from == pid || !a.Adjacent(b) || b.Empty() {
			// Not valid against this state. A rejection rather than fatal
			// -- a replayed entry must not kill the replica -- and rather
			// than a silent no-op, which reported success to a proposer
			// whose donor stayed sealed with nothing to unseal it.
			return n.rejectTxn(pid, index, c.GetStoreTs(), fmt.Errorf(
				"%w: merging %d [%d,%d) into %d [%d,%d)", ErrNotAdjacent, from, b.Lo, b.Hi, pid, a.Lo, a.Hi))
		}

		// MergeRange, not ExtractRange: the acceptor may have owned this
		// range before and still hold its split's tombstones over it,
		// newer than the versions coming back (see kv.MergeRange).
		moved, err := n.data.MergeRange(from, b.Lo, b.Hi, pid)
		if err != nil {
			return fmt.Errorf("cluster: merge %d into %d: extract: %w", from, pid, err)
		}
		widened := kv.VIDRange{Lo: min(a.Lo, b.Lo), Hi: max(a.Hi, b.Hi)}
		// The acceptor's ids count on from the last either has issued: above
		// the upper half's, if it has issued any, for the lower half's
		// counter would run into them. What the lower half had left is
		// given up.
		aNext, err := n.nextFreeID(pid, a)
		if err != nil {
			return err
		}
		bNext, err := n.nextFreeID(from, b)
		if err != nil {
			return err
		}
		bNext = pastVertices(bNext, moved)
		loNext, hiNext, hiLo := aNext, bNext, b.Lo
		if b.Lo < a.Lo {
			loNext, hiNext, hiLo = bNext, aNext, a.Lo
		}
		next := loNext
		if hiNext > hiLo {
			next = max(loNext, hiNext)
		}
		idBase, err := n.idBaseOp(pid, next)
		if err != nil {
			return err
		}
		// The moved rows keep their own versions; the bookkeeping is a
		// fresh write at the command's timestamp, and the donor's record
		// goes in the same batch as the acceptor's new range, so the two
		// never both claim the donor's slice.
		if err := n.data.ApplyVersionedOps(moved); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: write: %w", from, pid, err)
		}
		// The donor's locks moved with its rows and now hold the
		// acceptor's L back, from before its L passes the merge.
		if err := n.rebuildLocks(pid); err != nil {
			return err
		}
		// The moved rows carry the donor's ids: the acceptor names them too,
		// from the command's names (the proposer found no clash).
		book := []kv.Op{
			rangeOp(pid, widened, index),
			idBase,
			{Key: kv.PartitionRangeKey(from), Delete: true},
		}
		// The outcome, in the same batch: an abort of this merge arriving
		// later is then rejected, and the donor is never reopened.
		if s := c.GetSealIndex(); s > 0 {
			book = append(book, kv.Op{Key: kv.MergeOutcomeKey(pid, from, s), Val: []byte{kv.MergeOutcomeMerged}})
		}
		if err := n.applyOps(pid, c.GetStoreTs(), append(book, n.carriedOps(pid, c.GetNames())...)); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: bookkeeping: %w", from, pid, err)
		}
		if err := catalog.Refresh(n.data, pid); err != nil {
			return fmt.Errorf("cluster: merge %d into %d: reload catalog: %w", from, pid, err)
		}
		reportMerge = true
		log.Printf("cluster: node %d: partition %d absorbed partition %d; now holds [%d,%d)",
			n.cfg.NodeID, pid, from, widened.Lo, widened.Hi)
	} else if from == pid {
		return n.recordApplied(pid, index, c.GetStoreTs())
	}

	// The donor's group, rows and log outlive the merge by the retention
	// window, for laggards. Then they go.
	n.scheduleRetire(from)
	if err := n.recordApplied(pid, index, c.GetStoreTs()); err != nil {
		return err
	}
	if reportMerge {
		// Topology only: the moved rows are a copy under the acceptor's id,
		// not edge changes. Reported here because recordApplied is the
		// write that advances the acceptor's L, so NewestTS covers the
		// merge. The donor applied nothing of its own: its L is unchanged.
		n.emit(pid, c.GetStoreTs(), index, nil, &Topology{Kind: TopologyMergedFrom, Other: from})
		n.emit(from, c.GetStoreTs(), index, nil, &Topology{Kind: TopologyMergedInto, Other: pid})
	}
	return nil
}

// retireHook runs as a donor's retirement timer fires, before the
// retirement. A test seam: nil outside tests.
var retireHook func(from uint32)

// scheduleRetire arranges for a merged-away donor to be dropped after the
// retention window. Idempotent: a replay of the merge does not reset the
// clock.
func (n *Node) scheduleRetire(from uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.retiring == nil {
		n.retiring = map[uint32]*time.Timer{}
	}
	if _, pending := n.retiring[from]; pending {
		return
	}
	select {
	case <-n.gcOff:
		// Close has stopped the timers it found; nothing would stop this
		// one, and it would fire against closed stores. The merge is
		// durable: the next Open finds the donor and drops it then.
		return
	default:
	}
	// Counted in loops from arming until the retirement ends, or until
	// Close stops the timer before it fires: the retirement drops rows and
	// a raft log, and Close must not close the stores under it.
	n.loops.Add(1)
	n.retiring[from] = time.AfterFunc(n.donorRetention(), func() {
		defer n.loops.Done()
		if retireHook != nil {
			retireHook(from)
		}
		n.mu.Lock()
		delete(n.retiring, from)
		n.mu.Unlock()
		if err := n.retireDonor(from); err != nil {
			log.Printf("cluster: node %d: retire merged-away partition %d: %v", n.cfg.NodeID, from, err)
		}
	})
}

// retireDonor stops a merged-away partition's group and drops its rows
// and log. Idempotent. Refused while the partition still has a range
// record: that is a live partition, whatever else is true of it.
//
// A durable tombstone is written FIRST, in its own batch, and it outlives
// the drop: it lives under the reserved meta partition, not under the
// partition's prefix. Without it a merged-away partition that is in the
// static config (a base partition the nemesis merged) is started fresh at
// the next Open -- empty raftdb, so a brand-new 6-voter bootstrap -- and
// the cluster's surviving replicas, still leading that group id at a high
// index, heartbeat a commit the fresh node's log does not have, which
// panics etcd/raft. The tombstone makes the retirement survive a restart
// so the group is never resurrected.
func (n *Node) retireDonor(from uint32) error {
	if has, err := n.hasRangeRecord(from); err != nil || has {
		return err
	}
	// What the tombstone attests: this replica applied the partition's log
	// through its seal. Read before the group stops; anything it applies
	// after the seal is a rejection (it is sealed), so this is enough.
	var through uint64
	if idx, _, sealed, err := n.sealRecord(from); err != nil {
		return err
	} else if sealed {
		applied, err := n.readAppliedIndex(from)
		if err != nil {
			return err
		}
		if applied >= idx {
			through = idx
		}
	}
	if err := n.markRetired(from, through); err != nil {
		return fmt.Errorf("mark retired: %w", err)
	}
	return n.dropRetired(from)
}

// dropRetired drops what a donor marked retired (markRetired) still
// holds here: it stops its group and drops its rows, range record
// included, and its raft log.
func (n *Node) dropRetired(from uint32) error {
	n.stopGroup(from)
	if err := n.dropReplicaState(from); err != nil {
		return err
	}
	n.notifyDropped(from)
	log.Printf("cluster: node %d: retired merged-away partition %d", n.cfg.NodeID, from)
	return nil
}

// markRetired writes the durable retirement tombstone for pid. Written
// with SetAuto so it lands whether or not the store is managed; it is a
// blind single-key write under the meta partition, not a graph mutation.
//
// throughSeal, when non-zero, is pid's seal index, and records that this
// replica applied pid's log through it before retiring: the evidence a
// donor sealed for pid needs to be unsealed once pid is gone (see
// recoverSeal). Zero -- never sealed here, or not caught up to the seal,
// or a tombstone written before this was recorded -- attests nothing.
//
// On a node that keeps replica records, pid's record becomes a tombstone
// in the same batch, synced, at the ConfVer of pid's group if it is still
// running here, and 0 if it is not (a leftover donor dropped at Open).
func (n *Node) markRetired(pid uint32, throughSeal uint64) error {
	if !n.cfg.keepsRecords() {
		var v []byte
		if throughSeal > 0 {
			v = binary.BigEndian.AppendUint64(nil, throughSeal)
		}
		return n.data.SetAuto(kv.RetiredKey(pid), v)
	}
	if err := n.writeMeta(n.retiredOps(pid, throughSeal)); err != nil {
		return err
	}
	return n.data.Sync()
}

// retiredOps are markRetired's writes on a node that keeps replica
// records, for a caller that lands them in a batch of its own.
func (n *Node) retiredOps(pid uint32, throughSeal uint64) []kv.Op {
	var v []byte
	if throughSeal > 0 {
		v = binary.BigEndian.AppendUint64(nil, throughSeal)
	}
	var confVer uint64
	if g, err := n.group(pid); err == nil {
		confVer = g.ConfVer()
	}
	return []kv.Op{
		{Key: kv.RetiredKey(pid), Val: v},
		replicaOp(pid, ReplicaRecord{State: ReplicaTombstone, ConfVer: confVer}),
	}
}

// retiredThroughSeal reports whether this node's tombstone for pid attests
// that it applied pid's log through pid's seal. See markRetired.
func (n *Node) retiredThroughSeal(pid uint32) (bool, error) {
	var ok bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.RetiredKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = len(v) == 8 && binary.BigEndian.Uint64(v) > 0
		return nil
	})
	return ok, err
}

// isRetired reports whether this node has a retirement tombstone for pid.
func (n *Node) isRetired(pid uint32) (bool, error) {
	var found bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, err := x.Get(kv.RetiredKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	})
	return found, err
}

// dropLeftoverDonors retires every merged-away donor this replica still
// holds: a sealed partition with no range record. Run at open, where no
// group of theirs is started.
func (n *Node) dropLeftoverDonors() error {
	var sealed []uint32
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(k, _ []byte) error {
			if len(k) == kv.HdrLen && kv.Tag(k[kv.PIDLen]) == kv.TagSealed {
				sealed = append(sealed, kv.PartitionOf(k))
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	for _, pid := range sealed {
		if err := n.retireDonor(pid); err != nil {
			return fmt.Errorf("cluster: leftover donor %d: %w", pid, err)
		}
	}
	return nil
}

// stopGroup halts and forgets a partition's Raft group.
func (n *Node) stopGroup(pid uint32) {
	n.mu.Lock()
	g, ok := n.groups[pid]
	delete(n.groups, pid)
	delete(n.unfilled, pid)
	delete(n.removedPending, pid)
	n.mu.Unlock()
	if ok {
		g.Stop()
	}
}

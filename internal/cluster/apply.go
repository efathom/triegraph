package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// encodeBatch marshals a write's effects as the replicated command.
func encodeBatch(pid uint32, ops []kv.Op, commitTS uint64) ([]byte, error) {
	return encodeCheckedBatch(pid, ops, nil, commitTS)
}

// encodeCheckedBatch is encodeBatch carrying the reads the closure made;
// see WriteBatch.reads.
func encodeCheckedBatch(pid uint32, ops []kv.Op, reads []kv.Read, commitTS uint64) ([]byte, error) {
	wb := &rpc.WriteBatch{Pid: pid, CommitTs: commitTS, Ops: make([]*rpc.Op, 0, len(ops))}
	for _, op := range ops {
		wb.Ops = append(wb.Ops, &rpc.Op{Key: op.Key, Val: op.Val, Del: op.Delete})
	}
	for _, r := range reads {
		wb.Reads = append(wb.Reads, &rpc.ReadCheck{
			Key: r.Key, Hash: r.Hash, Absent: r.Absent,
			Range: r.Range, Prefix: r.Prefix, Seek: r.Seek, Upto: r.Upto,
		})
	}
	return proto.Marshal(&rpc.ClusterCommand{Cmd: &rpc.ClusterCommand_Write{Write: wb}})
}

// encodeSnapshotBatch marshals ops as a bare WriteBatch: one batch of a
// partition copy, or the whole of an old-format snapshot.
//
// It is NOT a log entry: it is installed by InstallSnapshot, which never
// goes through the apply switch. Wrapping it in a ClusterCommand would make
// it decode as a command with no partition id.
func encodeSnapshotBatch(pid uint32, ops []kv.Op) ([]byte, error) {
	wb := &rpc.WriteBatch{Pid: pid, Ops: make([]*rpc.Op, 0, len(ops))}
	for _, op := range ops {
		wb.Ops = append(wb.Ops, &rpc.Op{Key: op.Key, Val: op.Val, Del: op.Delete, Version: op.Version})
	}
	return proto.Marshal(wb)
}

// encodeSplit marshals a split command.
func encodeSplit(newPID uint32, splitAt, storeTS uint64, names []*rpc.CatalogName) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Split{
			Split: &rpc.SplitCommand{NewPid: newPID, SplitAt: splitAt, StoreTs: storeTS, Names: names},
		},
	})
}

// encodeMerge marshals a merge command.
func encodeMerge(from uint32, sealIndex, storeTS uint64, names []*rpc.CatalogName) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Merge{Merge: &rpc.MergeCommand{
			FromPid: from, SealIndex: sealIndex, StoreTs: storeTS, Names: names,
		}},
	})
}

func encodeSeal(storeTS uint64, acceptor uint32) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Seal{Seal: &rpc.SealCommand{StoreTs: storeTS, Acceptor: acceptor}},
	})
}

// ErrWriteConflict means a Write's closure decided from state that had
// moved by the time its effects were applied. Write re-runs the closure;
// a caller that sees it has exhausted the retries.
var ErrWriteConflict = errors.New("cluster: write conflict: the state the closure read has changed")

// ErrStaleTimestamp is the verdict on a command whose store timestamp is
// not above the newest one its partition has applied (L).
//
// Per partition, store timestamps are strictly increasing in LOG order.
// The proposer picks a command's timestamp before the command enters the
// log, and two nodes proposing to one partition race between the two: a
// write stamped 11 could apply after one stamped 12. A delta stream that
// resumes by timestamp then skips the 11, a snapshot built at 12 misses
// it, and a read at 12 is not repeatable. So the state machine refuses the
// late one -- identically on every replica, since L is replicated state --
// and the proposer takes a fresh timestamp and proposes again (see
// proposeFresh). After this, L is a promise: nothing this partition will
// ever apply carries a timestamp at or below it.
var ErrStaleTimestamp = errors.New("cluster: store timestamp is not above the partition's newest applied timestamp")

// appliedStateLen is the applied-state value: big-endian index || L. The
// value written before L existed is the index alone, 8 bytes, and reads
// as L = 0 -- no promise yet, so the first timestamped command is
// accepted and makes one.
const appliedStateLen = 16

// appliedOp is the op that records how far a partition's data has been
// applied, and the newest store timestamp that application carried. It
// rides in the same batch as the data it describes, so the index, L and
// the rows can never disagree after a crash.
func appliedOp(pid uint32, index, newest uint64) kv.Op {
	b := make([]byte, appliedStateLen)
	binary.BigEndian.PutUint64(b[:8], index)
	binary.BigEndian.PutUint64(b[8:], newest)
	return kv.Op{Key: kv.AppliedIndexKey(pid), Val: b}
}

// decodeAppliedState reads either form of the applied-state value.
func decodeAppliedState(pid uint32, v []byte) (index, newest uint64, err error) {
	switch len(v) {
	case 8:
		return binary.BigEndian.Uint64(v), 0, nil
	case appliedStateLen:
		return binary.BigEndian.Uint64(v[:8]), binary.BigEndian.Uint64(v[8:]), nil
	}
	return 0, 0, fmt.Errorf("cluster: partition %d applied state is %d bytes, want 8 or %d",
		pid, len(v), appliedStateLen)
}

// newestTS is the partition's L as this replica holds it.
//
// From memory, because every apply consults it and a store read per entry
// is a cost for nothing: the value only changes under this partition's own
// apply loop (landApplied, InstallSnapshot) or, for a split's child before
// its group exists, under its parent's. A partition not yet in the map is
// loaded from the applied state, and installed only if still absent, so a
// concurrent reader that loaded an older value cannot overwrite the newer
// one an apply has just set.
//
// Zero on an unmanaged store, always: it has no timestamps to order.
func (n *Node) newestTS(pid uint32) (uint64, error) {
	if !n.data.Managed() {
		return 0, nil
	}
	n.mu.RLock()
	l, ok := n.newest[pid]
	n.mu.RUnlock()
	if ok {
		return l, nil
	}
	_, l, err := n.readAppliedState(pid)
	if err != nil {
		return 0, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if cur, ok := n.newest[pid]; ok {
		return cur, nil
	}
	n.newest[pid] = l
	return l, nil
}

// setNewestTS records L after the batch that persisted it has landed.
// Unconditional: every recorded command's timestamp is above the L it was
// checked against, so the newest write is the largest.
func (n *Node) setNewestTS(pid uint32, l uint64) {
	if !n.data.Managed() {
		return
	}
	n.mu.Lock()
	n.newest[pid] = l
	n.mu.Unlock()
}

// forgetNewestTS drops the cached L, and the published closed timestamp,
// of a partition whose rows are gone.
func (n *Node) forgetNewestTS(pid uint32) {
	n.mu.Lock()
	delete(n.newest, pid)
	delete(n.published, pid)
	n.mu.Unlock()
}

// NewestAppliedTS is pid's published L: everything stamped at or below it
// has applied on this replica, and nothing it applies later -- a direct
// transaction's rows at commit_ts included -- is at or below it. It is
// ClosedTS: the raw newest store timestamp, held back below any lock a
// transaction still holds here. Zero on an unmanaged store.
func (n *Node) NewestAppliedTS(pid uint32) (uint64, error) {
	return n.ClosedTS(pid)
}

// requireFresh is the rule, and it runs FIRST in every apply function that
// lands rows at a store timestamp -- before seal checks, read checks, or a
// merge's wait for its donor. A stale command is a non-event: it records
// NOTHING, not even the applied index. That is what makes a replay
// deterministic: the kvdb index stays at the last accepted entry, L is
// unchanged, and the replayed entry meets the same L and the same verdict.
// (Recording the index instead would have to record L too, and then a
// stale command would be indistinguishable from an accepted one.)
//
// It first checks that the proposer ran in this replica's mode (sameMode):
// a mismatch fails the apply outright, never a stale verdict a proposer
// would retry.
func (n *Node) requireFresh(pid uint32, ts uint64) error {
	if err := n.sameMode(pid, ts); err != nil {
		return err
	}
	if !n.data.Managed() {
		return nil
	}
	l, err := n.newestTS(pid)
	if err != nil {
		return err
	}
	if ts <= l {
		return raftx.Reject(fmt.Errorf("%w: partition %d: %d <= %d", ErrStaleTimestamp, pid, ts, l))
	}
	return nil
}

// landApplied lands ops together with the applied state recording index
// and ts as the partition's newest, then advances the in-memory L. Every
// recorded command goes through here -- accepted, or rejected with a
// verdict other than staleness -- so every recorded command advances L.
// On an unmanaged store L is written as zero.
//
// The lock index is updated between the two: a lock the batch staged is
// in the index before L moves past the batch, so published L never
// passes a lock's start, and a lock the batch removed goes only once the
// rows it guarded have landed.
func (n *Node) landApplied(pid uint32, index, ts uint64, ops []kv.Op) error {
	newest := ts
	if !n.data.Managed() {
		newest = 0
	}
	if err := n.applyOps(pid, ts, append(ops, appliedOp(pid, index, newest))); err != nil {
		return err
	}
	if err := n.locks.note(pid, ops); err != nil {
		return err
	}
	n.setNewestTS(pid, newest)
	return nil
}

func (n *Node) recordApplied(pid uint32, index uint64, storeTS uint64) error {
	return n.landApplied(pid, index, storeTS, nil)
}

// applyOps lands a replicated batch on either kind of store.
//
// On a managed store the version is the timestamp the proposer chose and
// carried in the command; refusing zero rather than writing at it is what
// keeps a batch from being accepted and then invisible to every reader.
//
// Every caller passes the command's own timestamp, the idempotent replay
// paths of applySplit and applyMerge included (they record the index at
// the command's store_ts). Zero reaches here on a managed store only from
// a command that never carried one, which is a proposer bug.
//
// An op carrying its own Version keeps it -- a direct commit's rows, at
// commit_ts -- and the rest land at storeTS. That is two atomic commits,
// not one (see kv.Store.ApplyOpsVersionsFirst): the rows first, then the
// lock removal, counters, decision and applied state. A crash between them
// leaves the rows landed and the entry unapplied; the replay finds the
// locks still there and writes the same rows at the same commit_ts again,
// then the rest. Neither commit is ever split: one over Badger's
// single-transaction limit fails the apply, which stops the group, and
// txn.MaxDirectTxnBytes, enforced at prewrite, keeps a commit from
// reaching it.
func (n *Node) applyOps(pid uint32, storeTS uint64, ops []kv.Op) error {
	var err error
	if err := n.sameMode(pid, storeTS); err != nil {
		return err
	}
	switch {
	case !n.data.Managed():
		err = n.data.ApplyOps(ops)
	case hasVersioned(ops):
		err = n.data.ApplyOpsVersionsFirst(storeTS, ops)
	default:
		err = n.data.ApplyOpsAt(storeTS, ops)
	}
	if err == nil {
		// After the batch is durable: a catalog miss on a partition whose
		// names just landed (carried with rows, or by a split or merge)
		// must look at the store again, and only then.
		catalog.NoteWrites(n.data, ops)
	}
	return err
}

// ErrModeMismatch is a command or snapshot from a replica running in the
// other store mode (managed_store) reaching this one. The replicas of a
// partition must share one mode: a managed replica cannot land an
// unmanaged proposer's rows (they carry no timestamp) and an unmanaged one
// would land a managed proposer's rows unversioned. Either way they would
// diverge, so the apply fails -- stopping this replica's group, loudly --
// rather than reject the command (which the proposer applied) or land it.
var ErrModeMismatch = errors.New("cluster: replicas of one partition run in different store modes (managed_store)")

// sameMode checks a replicated command's store timestamp against this
// replica's mode: a managed proposer always stamps one (commitTS), an
// unmanaged one never does.
func (n *Node) sameMode(pid uint32, storeTS uint64) error {
	switch managed := n.data.Managed(); {
	case managed && storeTS == 0:
		return fmt.Errorf("%w: partition %d: this replica is managed and the command carries "+
			"no store timestamp (an unmanaged proposer)", ErrModeMismatch, pid)
	case !managed && storeTS != 0:
		return fmt.Errorf("%w: partition %d: this replica is unmanaged and the command carries "+
			"store timestamp %d (a managed proposer)", ErrModeMismatch, pid, storeTS)
	}
	return nil
}

// hasVersioned reports whether any op carries its own version.
func hasVersioned(ops []kv.Op) bool {
	for _, op := range ops {
		if op.Version != 0 {
			return true
		}
	}
	return false
}

// apply is the state machine: it runs on every replica, including the one
// that produced the batch, and must produce identical bytes on all of them.
//
// It is called from the group's loop goroutine and MUST NOT call back into
// the Group.
// apply decodes one committed entry and dispatches it.
func (n *Node) apply(pid uint32, index uint64, data []byte) error {
	var cmd rpc.ClusterCommand
	if err := proto.Unmarshal(data, &cmd); err != nil {
		// A verdict: these are the log's bytes, so every replica fails to
		// decode them identically.
		return raftx.Reject(fmt.Errorf(
			"cluster: partition %d: undecodable command at %d: %w", pid, index, err))
	}
	switch c := cmd.GetCmd().(type) {
	case *rpc.ClusterCommand_Write:
		return n.applyWrite(pid, index, c.Write)
	case *rpc.ClusterCommand_Split:
		return n.applySplit(pid, index, c.Split)
	case *rpc.ClusterCommand_Merge:
		return n.applyMerge(pid, index, c.Merge)
	case *rpc.ClusterCommand_Txn:
		return n.applyTxn(pid, index, c.Txn)
	case *rpc.ClusterCommand_Gc:
		return n.applyGC(pid, index, c.Gc)
	case *rpc.ClusterCommand_Seal:
		return n.applySeal(pid, index, c.Seal)
	case *rpc.ClusterCommand_Close:
		return n.applyClose(pid, index, c.Close)
	case *rpc.ClusterCommand_MergeAbort:
		return n.applyMergeAbort(pid, index, c.MergeAbort)
	case *rpc.ClusterCommand_Unseal:
		return n.applyUnseal(pid, index, c.Unseal)
	}
	return raftx.Reject(fmt.Errorf(
		"cluster: partition %d: unrecognised command at index %d", pid, index))
}

// applyWrite is the state machine: it runs on every replica, including the
// one that produced the batch, and must produce identical bytes on all.
func (n *Node) applyWrite(pid uint32, index uint64, wb *rpc.WriteBatch) error {
	if err := n.requireFresh(pid, wb.GetCommitTs()); err != nil {
		return err
	}
	if wb.GetPid() != pid {
		return raftx.Reject(fmt.Errorf(
			"cluster: batch for partition %d applied to partition %d", wb.GetPid(), pid))
	}
	if err := n.requireUnsealed(pid); err != nil {
		return n.rejectTxn(pid, index, wb.GetCommitTs(), err)
	}
	// The closure's reads, checked against THIS replica's state as of this
	// entry. Every replica holds the same bytes here, so every replica
	// reaches the same verdict; a mismatch is a write conflict, reported
	// to the proposer, which re-runs its closure.
	if rs := wb.GetReads(); len(rs) > 0 {
		reads := make([]kv.Read, len(rs))
		for i, r := range rs {
			reads[i] = kv.Read{
				Key: r.GetKey(), Hash: r.GetHash(), Absent: r.GetAbsent(),
				Range: r.GetRange(), Prefix: r.GetPrefix(), Seek: r.GetSeek(), Upto: r.GetUpto(),
			}
		}
		ok, err := n.data.CheckReads(reads)
		if err != nil {
			return fmt.Errorf("cluster: partition %d: checking reads at %d: %w", pid, index, err)
		}
		if !ok {
			return n.rejectTxn(pid, index, wb.GetCommitTs(), ErrWriteConflict)
		}
	}
	ops := make([]kv.Op, 0, len(wb.GetOps())+1)
	for _, op := range wb.GetOps() {
		// A key a transaction has locked is the transaction's until it
		// commits or rolls back: writing it now would either be overwritten
		// by the commit's row (a lost update) or land above a row the
		// commit then places beneath it. A conflict, so Write re-runs its
		// closure once the lock is gone. In log order, from replicated
		// state, so every replica refuses alike.
		if n.locks.held(pid, op.GetKey()) {
			return n.rejectTxn(pid, index, wb.GetCommitTs(),
				fmt.Errorf("%w: %x is locked by a transaction", ErrWriteConflict, op.GetKey()))
		}
		// Likewise a row of a vertex a transaction is deleting: the
		// delete validated the vertex's rows at its prewrite and removes
		// only those, so a row added now would dangle once it commits.
		if n.locks.deleting(pid, op.GetKey()) {
			return n.rejectTxn(pid, index, wb.GetCommitTs(),
				fmt.Errorf("%w: %x belongs to a vertex a transaction is deleting", ErrWriteConflict, op.GetKey()))
		}
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel()})
	}
	// The applied index rides in the SAME batch as the data. kv.ApplyOps is
	// one Badger write batch, so either both land or neither does.
	// On a managed store the version comes from the command. A timestamp
	// chosen here would differ per replica and the replicas would stop
	// being byte-for-byte identical, which is what
	// TestReplicasConvergeAfterALeaderRestart exists to assert.
	if err := n.landApplied(pid, index, wb.GetCommitTs(), ops); err != nil {
		return err
	}
	n.notifyApplied(pid, wb.GetCommitTs(), index, ops)
	return nil
}

// applyTxn runs one transactional step against this replica's copy.
//
// The command, not its effects: the step reads before it writes, so running
// it here — in log order, on state every replica agrees about — is what
// makes its check atomic. See internal/txn/command.go for why the effects
// form was not.
//
// Two outcomes, both normal. Either the step succeeds and its writes land
// with the applied index in one batch, or it is REJECTED — a write conflict,
// another transaction's lock — and nothing lands but the applied index. The
// rejection is identical on every replica, which is exactly why it is safe
// to report it to the proposer instead of treating it as a fault.
func (n *Node) applyTxn(pid uint32, index uint64, c *rpc.TxnCommand) error {
	// Before everything, the seal included: see requireFresh.
	if err := n.requireFresh(pid, c.GetStoreTs()); err != nil {
		return err
	}
	// A seal fences EVERY mutating step: prewrite, commit, rollback and
	// resolve alike. The donor's state at the seal entry is then a cut that
	// every acceptor replica extracts identically, so no post-seal record
	// can miss a copy. That is what makes the merge copy deterministic --
	// see internal_docs/adr/0002-topology-fence-and-reroute.md.
	//
	// #52 let COMMIT/RESOLVE/CHECK_PRIMARY through the seal because
	// rejecting the commit of an in-flight 2PC lost half a transfer. That
	// loss was real, but its cause was the DROP, not the refusal: the
	// ceremony of the drift was a refusal nobody retried. The refusal
	// returned here goes to the client, the router maps it to
	// txn.ErrMoved and invalidates the directory, and the coordinator
	// re-routes the step to the key's new owner and retries. A commit that
	// applied before the seal is in the copy and the retry finds no lock
	// (idempotent); a commit refused after the seal has not happened
	// anywhere, and the acceptor holds the copied lock and value for it.
	if err := n.requireUnsealed(pid); err != nil {
		return n.rejectTxn(pid, index, c.GetStoreTs(), err)
	}
	direct := isDirectStep(c.GetOp())
	if direct && !n.data.Managed() {
		// A direct step reads version timestamps (LatestVersion), which an
		// unmanaged store does not keep. The store's mode is the same on
		// every replica of a cluster, so this is a verdict like any other.
		return n.rejectTxn(pid, index, c.GetStoreTs(),
			fmt.Errorf("%w: partition %d: %v", ErrDirectNeedsManagedStore, pid, c.GetOp()))
	}
	// The keys the command NAMES, before it runs: see checkNamed. A verdict
	// like any other -- the range is replicated state, so every replica
	// reaches it from the same entry -- recorded the same way, applied index
	// included.
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	if err := checkNamed(pid, r, c); err != nil {
		return n.rejectTxn(pid, index, c.GetStoreTs(), err)
	}
	var (
		verdict error
		// rows is a direct commit's rows, each at Version=commit_ts.
		rows []kv.Op
	)
	// On a managed store Simulate reads at latest (MaxUint64), which is what
	// the direct steps' version checks need: every committed version, rows
	// at a commit_ts below raw L included. See docs/snapshot-reads.md.
	ops, err := n.data.Simulate(func(x *kv.Txn) error {
		if c.GetOp() == rpc.TxnOp_TXN_OP_DIRECT_COMMIT {
			rows, verdict = txn.ApplyDirectCommit(x, pid, c)
		} else {
			verdict = txn.ApplyCommand(x, pid, c)
		}
		// Returned so Simulate discards the partial effects of a step that
		// gave up half way through its keys.
		return verdict
	})
	if verdict != nil {
		// Not every error out of ApplyCommand is a verdict, and the
		// difference is the whole safety argument. Prewrite, CommitKeys and
		// recordedDecision all read locks and write records before they
		// decide, so a Badger read failure surfaces here looking exactly
		// like a write conflict. Reporting one as the other means this
		// replica records the applied index, writes nothing, and diverges
		// permanently from the replicas that committed — with the applied
		// indexes still agreeing, so nothing catches it.
		if !txn.IsRejection(verdict) {
			return fmt.Errorf("cluster: partition %d: transactional step at %d: %w",
				pid, index, verdict)
		}
		return n.rejectTxn(pid, index, c.GetStoreTs(), verdict)
	}
	if err != nil {
		return err
	}
	// A direct commit's rows go first, so a listener reads the graph change
	// before the bookkeeping that came with it.
	ops = append(rows, ops...)
	// Same stale-routing guard Write applies, and better placed: here it is
	// checked against the range as of this entry rather than as of whenever
	// the proposer happened to look.
	if err := checkRange(pid, r, ops); err != nil {
		return n.rejectTxn(pid, index, c.GetStoreTs(), err)
	}
	// The applied index rides in the SAME batch as the data, so either both
	// land or neither does. A direct commit's rows at commit_ts land in a
	// commit of their own just before it; see applyOps for why a crash
	// between the two is safe.
	if err := n.landApplied(pid, index, c.GetStoreTs(), ops); err != nil {
		return err
	}
	// A commit is reported where its rows are, at commit_ts. The event's
	// NewestTS is published L, which the lock held below start_ts until
	// this entry, so the event is never below a watermark already given.
	ts := c.GetStoreTs()
	if len(rows) > 0 {
		ts = c.GetCommitTs()
	}
	n.notifyApplied(pid, ts, index, ops)
	return nil
}

// checkNamed refuses a step that names a key this partition does not own,
// whatever the step would have produced.
//
// checkRange looks at a step's effects, and the steps that matter most here
// have none: CHECK_PRIMARY asks for a decision, and a retried commit or
// rollback finds its locks gone. On the parent of a split, which holds
// neither the lock nor the record of a transaction whose primary moved to
// the child, all three answered "rolled back" -- for a transaction that
// had committed, so a resolver rolled its other half back, and a
// coordinator retrying a commit whose reply was lost was told it had
// conflicted. A partition that does not own a key knows nothing about it
// and says so: the refusal is ErrOutOfRange, which the router reports as
// txn.ErrMoved, and the caller asks the key's owner.
//
// A key with no owning vertex (an external-id row) cannot be judged and is
// let through, as in checkRange. The Percolator steps other than
// CHECK_PRIMARY are left to checkRange.
func checkNamed(pid uint32, r kv.VIDRange, c *rpc.TxnCommand) error {
	if r == kv.FullRange() {
		return nil
	}
	var keys [][]byte
	switch c.GetOp() {
	case rpc.TxnOp_TXN_OP_CHECK_PRIMARY:
		keys = [][]byte{c.GetPrimary()}
	case rpc.TxnOp_TXN_OP_DIRECT_COMMIT, rpc.TxnOp_TXN_OP_DIRECT_ROLLBACK:
		keys = c.GetKeys()
	case rpc.TxnOp_TXN_OP_DIRECT_PREWRITE:
		keys = c.GetReads()
		for _, v := range c.GetVertices() {
			if !r.Contains(v.GetVid()) {
				return outOfRange(pid, r, v.GetVid())
			}
		}
	}
	for _, k := range keys {
		if vid, ok := kv.OwnerVID(k); ok && !r.Contains(vid) {
			return outOfRange(pid, r, vid)
		}
	}
	return nil
}

// ErrDirectNeedsManagedStore is the verdict on a direct-mode transaction
// step applied to an unmanaged store, which keeps no versions to check or
// to land rows at.
var ErrDirectNeedsManagedStore = errors.New("cluster: direct-mode transactions need a managed store")

// isDirectStep reports whether op is a direct-mode transaction step.
func isDirectStep(op rpc.TxnOp) bool {
	switch op {
	case rpc.TxnOp_TXN_OP_DIRECT_PREWRITE, rpc.TxnOp_TXN_OP_DIRECT_COMMIT, rpc.TxnOp_TXN_OP_DIRECT_ROLLBACK:
		return true
	}
	return false
}

// rejectTxn records a rejected step's applied index and marks the reason as
// a verdict for the apply loop.
//
// The index still has to advance. Without it a restart would replay this
// entry, reject it identically, and have gained nothing — and the entry would
// pin the partition's data index behind the log's for as long as nothing else
// was written.
//
// It records the step's store timestamp as the partition's newest, as an
// accepted command would: the timestamp passed requireFresh, so it is
// above L, and a rejection is as much a position in the timestamp order
// as an acceptance. Only a STALE command records nothing -- see
// requireFresh.
//
// Recording it is itself a store write, so it can fail on its own account.
// That failure is NOT a verdict and is returned unwrapped, which stops the
// group: a replica that cannot record how far it has applied is a replica
// that will replay from the wrong place.
func (n *Node) rejectTxn(pid uint32, index uint64, storeTS uint64, verdict error) error {
	if err := n.recordApplied(pid, index, storeTS); err != nil {
		return fmt.Errorf("cluster: partition %d: record applied index %d: %w", pid, index, err)
	}
	return raftx.Reject(verdict)
}

// readAppliedIndex reads the Raft index this partition's DATA reflects.
//
// From kvdb, deliberately. raftdb runs with SyncWrites on and kvdb does not,
// so after a crash raftdb's applied index can be ahead of the data. Starting
// raft from that number would skip entries the state machine never saw.
// appliedFloor reports the lowest index partition `group` must still be able
// to replay from, for the log-truncation loop.
//
// It answers from kvdb for the same reason startGroup does: raftdb's applied
// index is an upper bound that a crash can leave above the state machine, and
// recovery replays from the index kvdb honestly holds. Truncating on raftdb's
// index alone can therefore discard entries a restarting node still needs.
//
// An unreadable index yields zero, which keeps the entire log. Retaining too
// much costs disk; retaining too little costs a node that cannot recover from
// its own log at all.
func (n *Node) appliedFloor(group uint64) uint64 {
	idx, err := n.readAppliedIndex(uint32(group))
	if err != nil {
		return 0
	}
	return idx
}

func (n *Node) readAppliedIndex(pid uint32) (uint64, error) {
	idx, _, err := n.readAppliedState(pid)
	return idx, err
}

// readAppliedState reads the applied index and L from kvdb, at latest.
// Absent is (0, 0): nothing applied, no promise made.
func (n *Node) readAppliedState(pid uint32) (index, newest uint64, err error) {
	err = n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.AppliedIndexKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil // never applied anything
		}
		if err != nil {
			return err
		}
		index, newest, err = decodeAppliedState(pid, v)
		return err
	})
	return index, newest, err
}

// appliedIndex is readAppliedIndex without the error, for tests and metrics.
func (n *Node) appliedIndex(pid uint32) uint64 {
	i, _ := n.readAppliedIndex(pid)
	return i
}

// catalogNames collects partition pid's catalog entries for a command.
func (n *Node) catalogNames(pid uint32) ([]*rpc.CatalogName, error) {
	entries, err := catalog.Entries(n.data, pid)
	if err != nil {
		return nil, err
	}
	out := make([]*rpc.CatalogName, 0, len(entries))
	for _, e := range entries {
		out = append(out, &rpc.CatalogName{Ns: uint32(e.NS), Id: uint32(e.ID), Name: e.Name})
	}
	return out, nil
}

// carriedOps are the writes that put a command's names in pid's catalog.
// Only the command is read, never the local catalog: replicas of a
// partition can hold different catalogs, and an apply that looked at its
// own would diverge from its peers.
func (n *Node) carriedOps(pid uint32, names []*rpc.CatalogName) []kv.Op {
	entries := make([]catalog.Entry, 0, len(names))
	for _, nm := range names {
		entries = append(entries, catalog.Entry{NS: uint8(nm.GetNs()), ID: uint16(nm.GetId()), Name: nm.GetName()})
	}
	// Loud, but only a log: the command is what every replica applies, so
	// reading the local catalog here must not change a byte written. An
	// overwrite means the proposer's clash check missed something.
	if lines, err := catalog.Overwrites(n.data, pid, entries); err != nil {
		log.Printf("cluster: partition %d: check carried catalog names: %v", pid, err)
	} else {
		for _, l := range lines {
			log.Print(l)
		}
	}
	return catalog.EntryOps(pid, entries)
}

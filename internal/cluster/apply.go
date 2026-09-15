package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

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

// encodeSnapshotBatch marshals ops as a bare WriteBatch.
//
// A snapshot payload is NOT a log entry: it is installed by
// InstallSnapshot, which never goes through the apply switch. Wrapping it in
// a ClusterCommand would make it decode as a command with no partition id.
func encodeSnapshotBatch(pid uint32, ops []kv.Op) ([]byte, error) {
	wb := &rpc.WriteBatch{Pid: pid, Ops: make([]*rpc.Op, 0, len(ops))}
	for _, op := range ops {
		wb.Ops = append(wb.Ops, &rpc.Op{Key: op.Key, Val: op.Val, Del: op.Delete, Version: op.Version})
	}
	return proto.Marshal(wb)
}

// encodeSplit marshals a split command.
func encodeSplit(newPID uint32, splitAt, storeTS uint64) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Split{
			Split: &rpc.SplitCommand{NewPid: newPID, SplitAt: splitAt, StoreTs: storeTS},
		},
	})
}

// encodeMerge marshals a merge command.
func encodeMerge(from uint32, sealIndex, storeTS uint64) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Merge{Merge: &rpc.MergeCommand{
			FromPid: from, SealIndex: sealIndex, StoreTs: storeTS,
		}},
	})
}

func encodeSeal(storeTS uint64) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Seal{Seal: &rpc.SealCommand{StoreTs: storeTS}},
	})
}

// ErrWriteConflict means a Write's closure decided from state that had
// moved by the time its effects were applied. Write re-runs the closure;
// a caller that sees it has exhausted the retries.
var ErrWriteConflict = errors.New("cluster: write conflict: the state the closure read has changed")

// appliedOp is the op that records how far a partition's data has been
// applied. It rides in the same batch as the data it describes.
func appliedOp(pid uint32, index uint64) kv.Op {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	return kv.Op{Key: kv.AppliedIndexKey(pid), Val: b[:]}
}

func (n *Node) recordApplied(pid uint32, index uint64, storeTS uint64) error {
	return n.applyOps(pid, storeTS, []kv.Op{appliedOp(pid, index)})
}

// applyOps lands a replicated batch on either kind of store.
//
// On a managed store the version is the timestamp the proposer chose and
// carried in the command; refusing zero rather than writing at it is what
// keeps a batch from being accepted and then invisible to every reader.
//
// A split or merge replaying idempotently -- already applied, or invalid
// against this state -- records only the index and passes zero here on a
// managed store, which this refuses. That path must not be reached on a
// managed store; applySplit and applyMerge use the command's store_ts.
func (n *Node) applyOps(pid uint32, storeTS uint64, ops []kv.Op) error {
	if !n.data.Managed() {
		return n.data.ApplyOps(ops)
	}
	if storeTS == 0 {
		return raftx.Reject(fmt.Errorf(
			"cluster: partition %d: managed apply carries no store timestamp", pid))
	}
	return n.data.ApplyOpsAt(storeTS, ops)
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
	}
	return raftx.Reject(fmt.Errorf(
		"cluster: partition %d: unrecognised command at index %d", pid, index))
}

// applyWrite is the state machine: it runs on every replica, including the
// one that produced the batch, and must produce identical bytes on all.
func (n *Node) applyWrite(pid uint32, index uint64, wb *rpc.WriteBatch) error {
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
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel()})
	}
	// The applied index rides in the SAME batch as the data. kv.ApplyOps is
	// one Badger write batch, so either both land or neither does.
	// On a managed store the version comes from the command. A timestamp
	// chosen here would differ per replica and the replicas would stop
	// being byte-for-byte identical, which is what
	// TestReplicasConvergeAfterALeaderRestart exists to assert.
	if err := n.applyOps(pid, wb.GetCommitTs(), append(ops, appliedOp(pid, index))); err != nil {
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
	var verdict error
	ops, err := n.data.Simulate(func(x *kv.Txn) error {
		verdict = txn.ApplyCommand(x, pid, c)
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
	// Same stale-routing guard Write applies, and better placed: here it is
	// checked against the range as of this entry rather than as of whenever
	// the proposer happened to look.
	r, err := n.Range(pid)
	if err != nil {
		return err
	}
	if err := checkRange(pid, r, ops); err != nil {
		// A verdict like any other: the range is replicated state, so every
		// replica reaches this from the same entry. It goes through the same
		// path as a write conflict, applied index included — the previous
		// version returned here directly, leaving the data store's applied
		// index behind until some later command advanced it.
		return n.rejectTxn(pid, index, c.GetStoreTs(), err)
	}
	// The applied index rides in the SAME batch as the data, so either both
	// land or neither does.
	if err := n.applyOps(pid, c.GetStoreTs(), append(ops, appliedOp(pid, index))); err != nil {
		return err
	}
	n.notifyApplied(pid, c.GetStoreTs(), index, ops)
	return nil
}

// rejectTxn records a rejected step's applied index and marks the reason as
// a verdict for the apply loop.
//
// The index still has to advance. Without it a restart would replay this
// entry, reject it identically, and have gained nothing — and the entry would
// pin the partition's data index behind the log's for as long as nothing else
// was written.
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
	var idx uint64
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.AppliedIndexKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil // never applied anything
		}
		if err != nil {
			return err
		}
		if len(v) != 8 {
			return fmt.Errorf("cluster: partition %d applied index is %d bytes, want 8", pid, len(v))
		}
		idx = binary.BigEndian.Uint64(v)
		return nil
	})
	return idx, err
}

// appliedIndex is readAppliedIndex without the error, for tests and metrics.
func (n *Node) appliedIndex(pid uint32) uint64 {
	i, _ := n.readAppliedIndex(pid)
	return i
}

// deleteOps mirrors moved rows as deletes under their previous partition,
// for listeners: a split or merge takes the rows out of one partition as
// surely as it puts them in another.
func deleteOps(moved []kv.Op, oldPID uint32) []kv.Op {
	out := make([]kv.Op, 0, len(moved))
	for _, op := range moved {
		if op.Delete {
			continue
		}
		out = append(out, kv.Op{Key: kv.RewritePID(op.Key, oldPID), Delete: true})
	}
	return out
}

package txn

import (
	"errors"
	"fmt"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// This file is the transactional write path's replication contract.
//
// Every step below is a read-then-write: prewrite's conflict check reads
// locks and commit records before it stages anything, and commit and
// rollback both read the lock before they decide. Replicating the EFFECTS of
// such a step — running it on the proposing node and shipping the resulting
// Sets — makes the check meaningless the moment two nodes do it at once:
// each reads a state the other is already moving on from, both pass, and the
// second entry to apply overwrites the first. Measured before this landed: a
// counter incremented 300 times from three nodes finished at 100, and the
// bank invariant lost value on a healthy cluster with no faults at all.
//
// Replicated as COMMANDS they run at apply time, in Raft log order, against
// state every replica agrees about. The check is then atomic by
// construction, and there is nothing left for a latch to protect.

// PrewriteCommand stages a partition's mutations.
func PrewriteCommand(pid uint32, muts []Mutation, primary []byte, startTS, ttlMillis uint64) *rpc.TxnCommand {
	c := &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_PREWRITE, Pid: pid,
		Primary: primary, StartTs: startTS, TtlMs: ttlMillis,
		Muts: make([]*rpc.TxnMutation, 0, len(muts)),
	}
	for _, m := range muts {
		c.Muts = append(c.Muts, &rpc.TxnMutation{Key: m.Key, Val: m.Value, Kind: uint32(m.Kind)})
	}
	return c
}

// CommitCommand turns a transaction's locks into commit records.
func CommitCommand(pid uint32, keys [][]byte, startTS, commitTS uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_COMMIT, Pid: pid,
		Keys: keys, StartTs: startTS, CommitTs: commitTS,
	}
}

// RollbackCommand aborts a transaction's keys.
func RollbackCommand(pid uint32, keys [][]byte, startTS uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_ROLLBACK, Pid: pid, Keys: keys, StartTs: startTS,
	}
}

// CheckPrimaryCommand makes an in-doubt transaction's fate final.
//
// nowMillis travels in the command. A replica that consulted its own clock
// at apply time could find a lock expired that another replica found live,
// and the two would write different records from the same entry.
func CheckPrimaryCommand(pid uint32, primary []byte, startTS, nowMillis uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_CHECK_PRIMARY, Pid: pid,
		Primary: primary, StartTs: startTS, NowMs: nowMillis,
	}
}

// ResolveCommand applies a decided transaction's fate to one of its keys.
func ResolveCommand(pid uint32, key []byte, startTS uint64, st Status, commitTS uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_RESOLVE, Pid: pid, Keys: [][]byte{key},
		StartTs: startTS, CommitTs: commitTS, Status: encodeStatus(st),
	}
}

// DirectPrewriteCommand stages a partition's mutations in direct mode,
// validating reads and vertex reads without locking them and storing the
// partition's counter deltas with its locks. A vertex read's PID is the
// command's.
func DirectPrewriteCommand(pid uint32, muts []Mutation, reads [][]byte, vertices []kv.VertexRead, counters []CounterDelta, carried []kv.Op, primary []byte, startTS, ttlMillis uint64) *rpc.TxnCommand {
	c := PrewriteCommand(pid, muts, primary, startTS, ttlMillis)
	c.Op = rpc.TxnOp_TXN_OP_DIRECT_PREWRITE
	c.Reads = reads
	for _, v := range vertices {
		c.Vertices = append(c.Vertices, &rpc.VertexReadPb{Vid: v.VID, LabelsOnly: v.LabelsOnly})
	}
	for _, r := range carried {
		c.Carried = append(c.Carried, &rpc.TxnMutation{Key: r.Key, Val: r.Val, Kind: uint32(KindPut)})
	}
	c.Counters = make([]*rpc.CounterDelta, 0, len(counters))
	for _, d := range counters {
		c.Counters = append(c.Counters, &rpc.CounterDelta{Key: d.Key, Delta: d.Delta})
	}
	return c
}

// DirectCommitCommand commits a partition's direct locks. primaryHere marks
// the partition holding the primary key, whose commit decides the
// transaction.
func DirectCommitCommand(pid uint32, keys [][]byte, primaryHere bool, startTS, commitTS uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_DIRECT_COMMIT, Pid: pid,
		Keys: keys, StartTs: startTS, CommitTs: commitTS, PrimaryHere: primaryHere,
	}
}

// DirectRollbackCommand aborts a partition's direct locks.
func DirectRollbackCommand(pid uint32, keys [][]byte, primaryHere bool, startTS uint64) *rpc.TxnCommand {
	return &rpc.TxnCommand{
		Op: rpc.TxnOp_TXN_OP_DIRECT_ROLLBACK, Pid: pid,
		Keys: keys, StartTs: startTS, PrimaryHere: primaryHere,
	}
}

// ApplyDirectCommit executes a DIRECT_COMMIT and returns the rows it
// commits, each at Version=commit_ts, for the caller to land in the same
// batch as the lock removal. Same error contract as ApplyCommand.
func ApplyDirectCommit(x *kv.Txn, pid uint32, c *rpc.TxnCommand) ([]kv.Op, error) {
	if c.GetPid() != pid {
		return nil, fmt.Errorf("%w: command for partition %d applied to partition %d",
			ErrMalformedCommand, c.GetPid(), pid)
	}
	if c.GetOp() != rpc.TxnOp_TXN_OP_DIRECT_COMMIT {
		return nil, fmt.Errorf("%w: %v is not a direct commit", ErrMalformedCommand, c.GetOp())
	}
	return DirectCommit(x, pid, c.GetKeys(), c.GetPrimaryHere(),
		c.GetStartTs(), c.GetCommitTs())
}

// errDirectCommitNeedsRows refuses a DIRECT_COMMIT routed through
// ApplyCommand, which has no way to return the rows. Applying it there
// would delete the locks and record the decision while the rows themselves
// were dropped -- a committed transaction with no data. Deliberately NOT a
// rejection: it is a wiring bug in this build, and stopping the group is
// the safe response.
var errDirectCommitNeedsRows = errors.New("txn: a direct commit must be applied with ApplyDirectCommit")

// ApplyCommand executes one replicated step against a partition.
//
// It runs on EVERY replica, from the same bytes and the same state, and must
// therefore be a pure function of the two.
//
// Its error is TWO kinds of thing, and the caller must tell them apart with
// IsRejection. A verdict — a write conflict, another transaction's lock, a
// command this build cannot parse — is reached identically on every replica
// and is data to hand back to the proposer. Anything else came from the local
// store, was seen only here, and must stop the group rather than be reported
// as a decision the cluster made.
func ApplyCommand(x *kv.Txn, pid uint32, c *rpc.TxnCommand) error {
	if c.GetPid() != pid {
		return fmt.Errorf("%w: command for partition %d applied to partition %d",
			ErrMalformedCommand, c.GetPid(), pid)
	}
	switch c.GetOp() {
	case rpc.TxnOp_TXN_OP_PREWRITE:
		muts := make([]Mutation, 0, len(c.GetMuts()))
		for _, m := range c.GetMuts() {
			k := Kind(m.GetKind())
			if !k.valid() {
				// ErrMalformedCommand, not ErrCorruptRecord: these bytes came
				// off the Raft log, so every replica reads the same invalid
				// kind and rejects identically. ErrCorruptRecord is for bytes
				// read back from the local store, where one replica's answer
				// says nothing about another's.
				return fmt.Errorf("%w: mutation kind %d", ErrMalformedCommand, m.GetKind())
			}
			muts = append(muts, Mutation{Key: m.GetKey(), Value: m.GetVal(), Kind: k})
		}
		return Prewrite(x, pid, muts, c.GetPrimary(), c.GetStartTs(), c.GetTtlMs())
	case rpc.TxnOp_TXN_OP_COMMIT:
		return CommitKeys(x, pid, c.GetKeys(), c.GetStartTs(), c.GetCommitTs())
	case rpc.TxnOp_TXN_OP_ROLLBACK:
		return RollbackKeys(x, pid, c.GetKeys(), c.GetStartTs())
	case rpc.TxnOp_TXN_OP_CHECK_PRIMARY:
		// The status it returns is dropped here and read back by the
		// proposer from its own applied state. Only the WRITE — the rollback
		// record for an expired lock — has to be replicated; the answer is
		// already in the state machine.
		_, _, err := CheckPrimary(x, pid, c.GetPrimary(), c.GetStartTs(), c.GetNowMs())
		return err
	case rpc.TxnOp_TXN_OP_DIRECT_PREWRITE:
		muts := make([]Mutation, 0, len(c.GetMuts()))
		for _, m := range c.GetMuts() {
			// Kind is range-checked by DirectPrewrite, which accepts only a
			// put or a delete.
			muts = append(muts, Mutation{Key: m.GetKey(), Value: m.GetVal(), Kind: Kind(m.GetKind())})
		}
		counters := make([]CounterDelta, 0, len(c.GetCounters()))
		for _, d := range c.GetCounters() {
			counters = append(counters, CounterDelta{Key: d.GetKey(), Delta: d.GetDelta()})
		}
		vertices := make([]kv.VertexRead, 0, len(c.GetVertices()))
		for _, v := range c.GetVertices() {
			vertices = append(vertices, kv.VertexRead{PID: pid, VID: v.GetVid(), LabelsOnly: v.GetLabelsOnly()})
		}
		carried := make([]kv.Op, 0, len(c.GetCarried()))
		for _, r := range c.GetCarried() {
			carried = append(carried, kv.Op{Key: r.GetKey(), Val: r.GetVal()})
		}
		return DirectPrewrite(x, pid, muts, c.GetReads(), vertices, counters, carried, c.GetPrimary(),
			c.GetStartTs(), c.GetTtlMs())
	case rpc.TxnOp_TXN_OP_DIRECT_COMMIT:
		return errDirectCommitNeedsRows
	case rpc.TxnOp_TXN_OP_DIRECT_ROLLBACK:
		return DirectRollback(x, pid, c.GetKeys(), c.GetPrimaryHere(), c.GetStartTs())
	case rpc.TxnOp_TXN_OP_RESOLVE:
		if len(c.GetKeys()) != 1 {
			return fmt.Errorf("%w: resolve names %d keys, want exactly 1",
				ErrMalformedCommand, len(c.GetKeys()))
		}
		return ResolveOnPartition(x, pid, c.GetKeys()[0], c.GetStartTs(),
			DecodeStatus(c.GetStatus()), c.GetCommitTs())
	}
	// Not defaulted to anything. A command this build does not recognise
	// must not apply as something else: every replica would have to make the
	// same wrong guess, and one that did not would diverge silently.
	return fmt.Errorf("%w: unrecognised operation %v", ErrMalformedCommand, c.GetOp())
}

func encodeStatus(s Status) rpc.TxnStatus {
	switch s {
	case StatusCommitted:
		return rpc.TxnStatus_TXN_STATUS_COMMITTED
	case StatusRolledBack:
		return rpc.TxnStatus_TXN_STATUS_ROLLED_BACK
	}
	return rpc.TxnStatus_TXN_STATUS_PENDING
}

// DecodeStatus is the inverse. Anything unrecognised is PENDING, which
// ResolveOnPartition refuses to act on — the safe direction, because a
// pending key is retried and a wrongly decided one is torn.
func DecodeStatus(s rpc.TxnStatus) Status {
	switch s {
	case rpc.TxnStatus_TXN_STATUS_COMMITTED:
		return StatusCommitted
	case rpc.TxnStatus_TXN_STATUS_ROLLED_BACK:
		return StatusRolledBack
	}
	return StatusPending
}

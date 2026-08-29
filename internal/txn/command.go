package txn

import (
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

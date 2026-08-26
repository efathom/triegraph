package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// encodeBatch marshals a write's effects as the replicated command.
func encodeBatch(pid uint32, ops []kv.Op) ([]byte, error) {
	wb := &rpc.WriteBatch{Pid: pid, Ops: make([]*rpc.Op, 0, len(ops))}
	for _, op := range ops {
		wb.Ops = append(wb.Ops, &rpc.Op{Key: op.Key, Val: op.Val, Del: op.Delete})
	}
	return proto.Marshal(wb)
}

// apply is the state machine: it runs on every replica, including the one
// that produced the batch, and must produce identical bytes on all of them.
//
// It is called from the group's loop goroutine and MUST NOT call back into
// the Group.
func (n *Node) apply(pid uint32, index uint64, data []byte) error {
	var wb rpc.WriteBatch
	if err := proto.Unmarshal(data, &wb); err != nil {
		// Not a batch this build wrote. Refusing is the only safe answer:
		// skipping it would leave this replica's data one write behind every
		// other replica's, forever.
		return fmt.Errorf("cluster: partition %d: undecodable write batch: %w", pid, err)
	}
	if wb.GetPid() != pid {
		return fmt.Errorf("cluster: batch for partition %d applied to partition %d",
			wb.GetPid(), pid)
	}
	ops := make([]kv.Op, 0, len(wb.GetOps())+1)
	for _, op := range wb.GetOps() {
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel()})
	}
	// The applied index rides in the SAME batch as the data. kv.ApplyOps is
	// one Badger write batch, so either both land or neither does.
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	ops = append(ops, kv.Op{Key: kv.AppliedIndexKey(pid), Val: b[:]})
	return n.data.ApplyOps(ops)
}

// readAppliedIndex reads the Raft index this partition's DATA reflects.
//
// From kvdb, deliberately. raftdb runs with SyncWrites on and kvdb does not,
// so after a crash raftdb's applied index can be ahead of the data. Starting
// raft from that number would skip entries the state machine never saw.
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

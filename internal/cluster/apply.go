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
		wb.Ops = append(wb.Ops, &rpc.Op{Key: op.Key, Val: op.Val, Del: op.Delete})
	}
	return proto.Marshal(wb)
}

// encodeSplit marshals a split command.
func encodeSplit(newPID uint32, splitAt uint64) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Split{
			Split: &rpc.SplitCommand{NewPid: newPID, SplitAt: splitAt},
		},
	})
}

// encodeMerge marshals a merge command.
func encodeMerge(from uint32) ([]byte, error) {
	return proto.Marshal(&rpc.ClusterCommand{
		Cmd: &rpc.ClusterCommand_Merge{Merge: &rpc.MergeCommand{FromPid: from}},
	})
}

// appliedOp is the op that records how far a partition's data has been
// applied. It rides in the same batch as the data it describes.
func appliedOp(pid uint32, index uint64) kv.Op {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	return kv.Op{Key: kv.AppliedIndexKey(pid), Val: b[:]}
}

func (n *Node) recordApplied(pid uint32, index uint64) error {
	return n.data.ApplyOps([]kv.Op{appliedOp(pid, index)})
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
		return fmt.Errorf("cluster: partition %d: undecodable command at %d: %w", pid, index, err)
	}
	switch c := cmd.GetCmd().(type) {
	case *rpc.ClusterCommand_Write:
		return n.applyWrite(pid, index, c.Write)
	case *rpc.ClusterCommand_Split:
		return n.applySplit(pid, index, c.Split)
	case *rpc.ClusterCommand_Merge:
		return n.applyMerge(pid, index, c.Merge)
	}
	return fmt.Errorf("cluster: partition %d: unrecognised command at index %d", pid, index)
}

// applyWrite is the state machine: it runs on every replica, including the
// one that produced the batch, and must produce identical bytes on all.
func (n *Node) applyWrite(pid uint32, index uint64, wb *rpc.WriteBatch) error {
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
	ops = append(ops, appliedOp(pid, index))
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

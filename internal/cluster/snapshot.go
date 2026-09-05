package cluster

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// GenerateSnapshot dumps a partition's whole keyspace, returning the Raft
// index the dump corresponds to.
//
// The payload is a WriteBatch — the same codec a normal write uses — so
// installing a snapshot and applying a write are the same operation with a
// different scope. The applied-index key is inside the partition prefix, so
// it rides along and the dump is self-describing.
//
// LIMIT: one message. A partition larger than the 32 MiB gRPC cap
// (spec §11.4) cannot be transferred this way. Chunked streaming is plan 2.
func (n *Node) GenerateSnapshot(pid uint32) (uint64, []byte, error) {
	var (
		ops   []kv.Op
		index uint64
	)
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.PartitionPrefix(pid), func(k, v []byte) error {
			ops = append(ops, kv.Op{Key: k, Val: v})
			return nil
		})
	})
	if err != nil {
		return 0, nil, err
	}
	// Read the index from the dump itself rather than separately: a
	// concurrently advancing applied index would otherwise label the payload
	// with a position it does not hold.
	want := kv.AppliedIndexKey(pid)
	for _, op := range ops {
		if bytes.Equal(op.Key, want) && len(op.Val) == 8 {
			index = binary.BigEndian.Uint64(op.Val)
		}
	}
	if index == 0 {
		// No-snapshot-needed, NOT an error. A healthy partition that has
		// applied nothing data-bearing (empty, or only raft-internal
		// entries) has no state to dump; reporting this as an error wedges
		// its group, because raftx treats a SnapshotFunc error as fatal
		// and stops the Ready pump. The caller (maybeSnapshot) treats a
		// zero index with no payload as "nothing to do".
		return 0, nil, nil
	}
	data, err := encodeSnapshotBatch(pid, ops)
	if err != nil {
		return 0, nil, err
	}
	return index, data, nil
}

// InstallSnapshot replaces a partition's data with a snapshot's.
//
// It DROPS the prefix first. Merging would leave behind whatever this node
// holds that the snapshot does not — state from a history it is abandoning,
// which is precisely what a snapshot install exists to discard.
func (n *Node) InstallSnapshot(pid uint32, index uint64, data []byte) error {
	var wb rpc.WriteBatch
	if err := proto.Unmarshal(data, &wb); err != nil {
		return fmt.Errorf("cluster: partition %d: undecodable snapshot: %w", pid, err)
	}
	if wb.GetPid() != pid {
		return fmt.Errorf("cluster: snapshot for partition %d installed into partition %d",
			wb.GetPid(), pid)
	}
	if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
		return fmt.Errorf("cluster: partition %d: drop before install: %w", pid, err)
	}
	ops := make([]kv.Op, 0, len(wb.GetOps())+1)
	for _, op := range wb.GetOps() {
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel()})
	}
	// The index is written explicitly as well as riding in the dump: a
	// snapshot generated before the applied-index key existed would
	// otherwise install with no position at all.
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	ops = append(ops, kv.Op{Key: kv.AppliedIndexKey(pid), Val: b[:]})
	return n.data.ApplyOps(ops)
}

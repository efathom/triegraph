package cluster

import (
	"bytes"
	"fmt"
	"slices"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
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
// (spec §11.4) cannot be transferred this way, and the dump stops with
// raftx.ErrSnapshotTooLarge as soon as it passes Config.MaxSnapshotBytes,
// holding no more than that. Chunked streaming is plan 2; see
// docs/partition-size-limits.md.
func (n *Node) GenerateSnapshot(pid uint32) (uint64, []byte, error) {
	limit := n.snapshotLimit()
	var (
		ops   []kv.Op
		index uint64
		size  int
		one   rpc.Op
	)
	// Every VERSION of every key, tombstones included. On a managed store
	// a snapshot of latest values would install a replica that answers a
	// read at an old timestamp differently from the peers it was copied
	// from. On an unmanaged store this is the plain scan it always was.
	err := n.data.ScanVersions(kv.PartitionPrefix(pid), func(op kv.Op) error {
		// What the op adds to the encoded batch, exactly.
		one.Key, one.Val, one.Del, one.Version = op.Key, op.Val, op.Delete, op.Version
		size += protowire.SizeBytes(proto.Size(&one)) + 1
		if size > limit {
			return fmt.Errorf("%w: partition %d is over %d bytes", raftx.ErrSnapshotTooLarge, pid, limit)
		}
		ops = append(ops, op)
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	// Read the index from the dump itself rather than separately: a
	// concurrently advancing applied index would otherwise label the payload
	// with a position it does not hold.
	// Newest version first per key, so the first live hit is current.
	want := kv.AppliedIndexKey(pid)
	for _, op := range ops {
		if bytes.Equal(op.Key, want) && !op.Delete {
			// An undecodable value is corruption, not "nothing to dump":
			// answering no-snapshot-needed would hide it until a follower
			// that needs this snapshot never gets one.
			i, _, err := decodeAppliedState(pid, op.Val)
			if err != nil {
				return 0, nil, err
			}
			index = i
			break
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
	if len(data) > limit {
		return 0, nil, fmt.Errorf("%w: partition %d is %d bytes, over %d", raftx.ErrSnapshotTooLarge, pid, len(data), limit)
	}
	return index, data, nil
}

// CheckSnapshot reports whether InstallSnapshot would accept data for pid,
// without changing anything: it decodes the payload and checks its
// partition and store mode. raftx calls it before persisting a received
// snapshot (GroupConfig.CheckSnapshot), so one this replica can never
// install stops only its group instead of failing every restart.
func (n *Node) CheckSnapshot(pid uint32, data []byte) error {
	_, _, _, err := n.checkSnapshot(pid, data)
	return err
}

// checkSnapshot decodes and checks a snapshot payload: the rows to install,
// the sender's L and, on a managed store, the newest version it carries.
func (n *Node) checkSnapshot(pid uint32, data []byte) (ops []kv.Op, newest, top uint64, err error) {
	var wb rpc.WriteBatch
	if err := proto.Unmarshal(data, &wb); err != nil {
		return nil, 0, 0, fmt.Errorf("cluster: partition %d: undecodable snapshot: %w", pid, err)
	}
	if wb.GetPid() != pid {
		return nil, 0, 0, fmt.Errorf("cluster: snapshot for partition %d installed into partition %d",
			wb.GetPid(), pid)
	}
	ops = make([]kv.Op, 0, len(wb.GetOps())+1)
	// The sender's L rides in its applied state, newest version first.
	// Installing it is what keeps the ordering rule a replicated fact: a
	// replica caught up by snapshot must refuse exactly the commands its
	// peers refuse, so it must hold the L they hold. A legacy 8-byte value
	// carries none, and reads as zero on every replica alike.
	haveApplied := false
	want := kv.AppliedIndexKey(pid)
	for _, op := range wb.GetOps() {
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel(), Version: op.GetVersion()})
		if !haveApplied && !op.GetDel() && bytes.Equal(op.GetKey(), want) {
			haveApplied = true
			// Refused, not defaulted to zero: a replica installing L=0
			// would accept commands its peers reject, and diverge.
			_, l, err := decodeAppliedState(pid, op.GetVal())
			if err != nil {
				return nil, 0, 0, fmt.Errorf("cluster: partition %d: snapshot: %w", pid, err)
			}
			newest = l
		}
	}
	// On a managed store the explicit index goes at the newest version any
	// row in the dump carries: above everything installed, so a read at
	// latest finds it, and no newer than the sender's own state.
	if n.data.Managed() {
		for _, op := range ops {
			if op.Version > top {
				top = op.Version
			}
		}
		if top == 0 {
			return nil, 0, 0, fmt.Errorf("%w: partition %d: this replica is managed and the snapshot carries "+
				"no versions (an unmanaged sender)", ErrModeMismatch, pid)
		}
	} else if hasVersioned(ops) {
		return nil, 0, 0, fmt.Errorf("%w: partition %d: this replica is unmanaged and the snapshot carries "+
			"versioned rows (a managed sender)", ErrModeMismatch, pid)
	}
	return ops, newest, top, nil
}

// installRows writes a snapshot's rows. A variable so that a test can kill
// an install part way.
var installRows = (*kv.Store).ApplyVersionedOps

// InstallSnapshot replaces a partition's data with a snapshot's.
//
// The rows are more than one Badger commit can hold, so a kill can land in
// the middle of them, and what makes that harmless is that a torn install
// never looks finished:
//
//   - The applied state is written LAST, in a commit of its own. The dump
//     carries the sender's, as a row like any other, and it is left out
//     here: landing among the first rows it would say "applied through
//     N" over a fraction of N's rows, for good -- nothing would ever be
//     installed over it again, and reads here would be short.
//   - A marker outside the partition's prefix says the install is under
//     way. The rows include the partition's range record, by which a
//     partition born of a split is found at the next start, and its seal,
//     by which a merged-away one is found and dropped: a torn copy of
//     either is wrong. See recoverInstalls.
//
// It DROPS the prefix first. Merging would leave behind whatever this node
// holds that the snapshot does not — state from a history it is abandoning,
// which is precisely what a snapshot install exists to discard.
func (n *Node) InstallSnapshot(pid uint32, index uint64, data []byte) error {
	ops, newest, top, err := n.checkSnapshot(pid, data)
	if err != nil {
		return err
	}
	// Dropped only once the payload has been read and checked in full, so
	// every refusal above leaves this replica's state as it was.
	if err := n.data.SetAuto(kv.InstallingKey(pid), []byte{1}); err != nil {
		return fmt.Errorf("cluster: partition %d: mark install: %w", pid, err)
	}
	if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
		return fmt.Errorf("cluster: partition %d: drop before install: %w", pid, err)
	}
	managed := n.data.Managed()
	if !managed {
		newest, top = 0, index // listeners hear of an unmanaged install by its index
	}
	// The rows, each at the version it had on the sender, so this replica's
	// history matches its peers' -- without the sender's applied state.
	applied := kv.AppliedIndexKey(pid)
	rows := slices.DeleteFunc(ops, func(op kv.Op) bool { return bytes.Equal(op.Key, applied) })
	if err := installRows(n.data, rows); err != nil {
		return fmt.Errorf("cluster: partition %d: install: %w", pid, err)
	}
	// The installed locks hold L back, so they are indexed before L is set.
	if err := n.rebuildLocks(pid); err != nil {
		return err
	}
	// Now it is complete, and says so.
	idx := appliedOp(pid, index, newest)
	if managed {
		idx.Version = top
	}
	if err := n.data.ApplyVersionedOps([]kv.Op{idx}); err != nil {
		return fmt.Errorf("cluster: partition %d: install: record applied: %w", pid, err)
	}
	if err := n.data.SetAuto(kv.InstallingKey(pid), nil); err != nil {
		return fmt.Errorf("cluster: partition %d: unmark install: %w", pid, err)
	}
	if managed {
		// Set, not merely forgotten, once the rows are in: the install runs
		// on the partition's own apply loop, so no check races it, and an
		// unconditional set overrides whatever a concurrent
		// NewestAppliedTS cached from the store while the prefix was
		// dropped.
		n.setNewestTS(pid, newest)
	}
	return n.installed(pid, top)
}

// recoverInstalls finds the partitions whose snapshot install a kill cut
// off, drops what was installed of each, and returns them: they are hosted
// here, whatever their rows say. raftx persists a snapshot before
// installing it, so starting such a partition's group with nothing applied
// installs it again. Run at open, before anything reads the rows.
func (n *Node) recoverInstalls() ([]uint32, error) {
	var torn []uint32
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.InstallingPrefix(), func(k, v []byte) error {
			if len(v) > 0 {
				torn = append(torn, kv.RetiredPIDOf(k))
			}
			return nil
		})
	}); err != nil {
		return nil, err
	}
	for _, pid := range torn {
		if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
			return nil, fmt.Errorf("cluster: partition %d: drop an unfinished install: %w", pid, err)
		}
	}
	return torn, nil
}

// installed finishes an install: the partition's catalog rows were replaced
// under the shared handle, which must re-read them, and listeners are told.
func (n *Node) installed(pid uint32, ts uint64) error {
	if err := catalog.Refresh(n.data, pid); err != nil {
		return fmt.Errorf("cluster: partition %d: reload catalog after install: %w", pid, err)
	}
	n.notifyInstalled(pid, ts)
	return nil
}

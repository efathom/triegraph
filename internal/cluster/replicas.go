package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"

	"triegraph/internal/kv"
)

// ReplicaState is what this node holds of a partition (spec §1 of the
// replica repair design).
type ReplicaState uint8

const (
	// ReplicaNormal is a replica this node hosts: Open starts it.
	ReplicaNormal ReplicaState = iota + 1
	// ReplicaPlaceholder is a replica PD ordered here that a copy has not
	// filled yet. Open starts it too, so the copy can arrive.
	ReplicaPlaceholder
	// ReplicaTombstone is a replica removed from this node, or a donor
	// merged away. Open never starts it.
	ReplicaTombstone
)

// ReplicaRecord is this node's record of one partition replica. The
// records are the node's topology on a node that links to PD: Open starts
// the partitions they name as normal or placeholder, and nothing else.
type ReplicaRecord struct {
	State   ReplicaState
	ConfVer uint64 // at creation; for a tombstone, at removal
	// Range is a placeholder's range, from PD's order: it holds no range
	// record of its own until a copy brings one, and createReplica checks
	// a new placeholder against it. Empty in every other record.
	Range kv.VIDRange
}

// keepsRecords reports whether this node keeps replica records. A node
// with no PD keeps the static config as its whole topology, as before.
func (c Config) keepsRecords() bool { return len(c.PD) > 0 || c.LinksPD }

// encodeReplicaRecord is the record's value: the state byte, then the
// ConfVer, big-endian, then -- only when it is not empty -- the range's
// bounds, big-endian.
func encodeReplicaRecord(r ReplicaRecord) []byte {
	b := binary.BigEndian.AppendUint64([]byte{byte(r.State)}, r.ConfVer)
	if !r.Range.Empty() {
		b = binary.BigEndian.AppendUint64(b, r.Range.Lo)
		b = binary.BigEndian.AppendUint64(b, r.Range.Hi)
	}
	return b
}

func decodeReplicaRecord(pid uint32, v []byte) (ReplicaRecord, error) {
	if len(v) != 9 && len(v) != 25 {
		return ReplicaRecord{}, fmt.Errorf("cluster: partition %d's replica record is %d bytes, want 9 or 25", pid, len(v))
	}
	r := ReplicaRecord{State: ReplicaState(v[0]), ConfVer: binary.BigEndian.Uint64(v[1:9])}
	if len(v) == 25 {
		r.Range = kv.VIDRange{Lo: binary.BigEndian.Uint64(v[9:17]), Hi: binary.BigEndian.Uint64(v[17:25])}
	}
	if r.State < ReplicaNormal || r.State > ReplicaTombstone {
		return ReplicaRecord{}, fmt.Errorf("cluster: partition %d's replica record has unknown state %d", pid, v[0])
	}
	return r, nil
}

// replicaOp writes pid's record as one op of a larger batch.
func replicaOp(pid uint32, r ReplicaRecord) kv.Op {
	return kv.Op{Key: kv.ReplicaStateKey(pid), Val: encodeReplicaRecord(r)}
}

// replicaRecord reads pid's record; false when there is none.
func (n *Node) replicaRecord(pid uint32) (ReplicaRecord, bool, error) {
	var (
		r     ReplicaRecord
		found bool
	)
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.ReplicaStateKey(pid))
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		r, err = decodeReplicaRecord(pid, v)
		return err
	})
	return r, found, err
}

// putReplicaRecord writes pid's record and syncs it: the data store does
// not sync its writes, and a record lost to a crash changes what the node
// starts.
func (n *Node) putReplicaRecord(pid uint32, r ReplicaRecord) error {
	if err := n.writeMeta([]kv.Op{replicaOp(pid, r)}); err != nil {
		return fmt.Errorf("cluster: record partition %d: %w", pid, err)
	}
	return n.data.Sync()
}

// writeMeta lands node-local meta records (under kv.MetaPID) in one batch.
//
// On a managed store at a version above every one the store holds, not
// at SetAuto's counter: a split writes its child's record at the split's
// timestamp, which is PD's and runs far ahead of that counter, so a later
// tombstone written with SetAuto would land below it and stay hidden
// under the split's record.
func (n *Node) writeMeta(ops []kv.Op) error {
	if !n.data.Managed() {
		return n.data.ApplyOps(ops)
	}
	return n.data.ApplyOpsAt(max(n.data.MaxVersion(), n.data.LastCommit())+1, ops)
}

// replicaRecords reads every record this node holds.
func (n *Node) replicaRecords() (map[uint32]ReplicaRecord, error) {
	out := map[uint32]ReplicaRecord{}
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.ReplicaStatePrefix(), func(k, v []byte) error {
			pid := kv.MetaPIDOf(k)
			r, err := decodeReplicaRecord(pid, v)
			if err != nil {
				return err
			}
			out[pid] = r
			return nil
		})
	})
	return out, err
}

// recordsSeeded reports whether this node has seeded its replica records.
func (n *Node) recordsSeeded() (bool, error) {
	var found bool
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		_, err := x.Get(kv.ReplicasSeededKey())
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		found = err == nil
		return err
	})
	return found, err
}

// seedReplicaRecords writes, on the first start of a node that keeps
// records, the records of what it actually hosts: what the previous
// release's Open started -- configured voters and learners, and split
// children found by their range records -- as normal, and retired donors
// as tombstones. A partition that already has a record keeps it.
//
// One synced batch, with the seeded marker: a crash leaves all of them or
// none, and the next start seeds again. The marker is written even when
// there is nothing to record, so a node that hosted nothing at the
// upgrade does not take a partition added to its config later.
func (n *Node) seedReplicaRecords(discovered map[uint32][]uint64) error {
	cfg := n.cfg
	have, err := n.replicaRecords()
	if err != nil {
		return err
	}
	recs := map[uint32]ReplicaRecord{}
	for pid := range cfg.Partitions {
		if cfg.Hosts(pid) || cfg.HostsAsLearner(pid) {
			recs[pid] = ReplicaRecord{State: ReplicaNormal}
		}
	}
	for pid := range discovered {
		if _, ok := cfg.Partitions[pid]; !ok {
			recs[pid] = ReplicaRecord{State: ReplicaNormal}
		}
	}
	err = n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.RetiredPrefix(), func(k, _ []byte) error {
			recs[kv.MetaPIDOf(k)] = ReplicaRecord{State: ReplicaTombstone}
			return nil
		})
	})
	if err != nil {
		return err
	}
	ops := make([]kv.Op, 0, len(recs)+1)
	for pid, r := range recs {
		if _, ok := have[pid]; !ok {
			ops = append(ops, replicaOp(pid, r))
		}
	}
	seeded := len(ops)
	ops = append(ops, kv.Op{Key: kv.ReplicasSeededKey(), Val: []byte{1}})
	if err := n.writeMeta(ops); err != nil {
		return fmt.Errorf("cluster: seed replica records: %w", err)
	}
	if err := n.data.Sync(); err != nil {
		return fmt.Errorf("cluster: seed replica records: %w", err)
	}
	log.Printf("cluster: node %d: recorded the %d replicas it holds; they, not the config, now say what it hosts",
		cfg.NodeID, seeded)
	return nil
}

// startRecorded starts every partition recorded as normal or placeholder,
// and nothing else. A partition the config lists for this node with no
// record is not started, and the log says so.
func (n *Node) startRecorded(discovered map[uint32][]uint64) error {
	cfg := n.cfg
	recs, err := n.replicaRecords()
	if err != nil {
		return err
	}
	for pid := range cfg.Partitions {
		if !cfg.Hosts(pid) && !cfg.HostsAsLearner(pid) {
			continue
		}
		if _, ok := recs[pid]; !ok {
			log.Printf("cluster: node %d: config lists partition %d, which this node's records do not hold; "+
				"not started (the records, not the config, say what this node hosts)", cfg.NodeID, pid)
		}
	}
	for pid, r := range recs {
		if r.State != ReplicaNormal && r.State != ReplicaPlaceholder {
			continue
		}
		// The voters matter only to a group with no raft state yet, which
		// bootstraps from them; as before, the config's for a voter, the
		// inherited ones for a split child, and none otherwise. None for a
		// placeholder either: a copy fills it, never a bootstrap.
		var p Partition
		switch voters, found := discovered[pid]; {
		case r.State == ReplicaPlaceholder:
		case cfg.Hosts(pid):
			p = cfg.Partitions[pid]
		case found && !cfg.HostsAsLearner(pid):
			if _, configured := cfg.Partitions[pid]; !configured {
				p = Partition{Voters: voters}
			}
		}
		// A retired donor's record is tombstoned with its RetiredKey, in
		// one batch; this catches one that is not, however it came about.
		if retired, err := n.isRetired(pid); err != nil {
			return err
		} else if retired {
			log.Printf("cluster: node %d: partition %d is recorded as %v but retired; not started",
				cfg.NodeID, pid, r.State)
			continue
		}
		if err := n.startGroup(pid, p); err != nil {
			return err
		}
	}
	return nil
}

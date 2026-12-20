package cluster

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

// storeIdentity is the record a node's two stores each keep: the store id
// a directory was created for, and the random incarnation drawn then.
type storeIdentity struct{ id, incarnation uint64 }

func (s storeIdentity) encode() []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, s.id), s.incarnation)
}

func decodeIdentity(where string, v []byte) (storeIdentity, error) {
	if len(v) != 16 {
		return storeIdentity{}, fmt.Errorf("cluster: the %s directory's store identity is %d bytes, want 16", where, len(v))
	}
	return storeIdentity{binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:])}, nil
}

// loadIdentity judges this node's store identity, writing it on the first
// open, and returns the incarnation every heartbeat carries.
//
// The identity is kept in both stores, so that losing either directory
// alone is caught: an empty raft store under an id that voted has lost
// its votes and commit state, which breaks raft's safety, and an empty
// data store under an id with raft state has lost what that state says
// was applied. So:
//
//   - neither has it (a first open, or the upgrade from a release that
//     kept none): draw one, and write it to the raft store, then the data
//     store;
//   - only the data store has it, and the raft store holds raft state: the
//     upgrade from the release that kept it in the data store alone, so
//     finish by writing it to the raft store;
//   - only the data store has it, and the raft store holds nothing: the
//     raft directory was lost, so refuse;
//   - only the raft store has it, and the raft store holds raft state: the
//     data directory was lost, so refuse;
//   - only the raft store has it, and the raft store holds nothing else: a
//     first open cut short between the two writes, before any group ran,
//     so finish by writing it to the data store;
//   - both have it, and they differ: two nodes' directories, so refuse.
//
// The raft store is written first on purpose. Written second, a first
// open cut short between the writes would leave the data store's record
// and an empty raft store, which is exactly a lost raft directory, and
// the node could never open again.
//
// A record naming another store id is refused whichever store holds it:
// that directory's state would speak for a store it never belonged to.
//
// The data store's record is written like a replica record -- above every
// version the store holds, then synced -- so a managed store's reads see
// it and a crash cannot lose it.
func (n *Node) loadIdentity() (uint64, error) {
	data, inData, err := n.dataIdentity()
	if err != nil {
		return 0, err
	}
	raw, inRaft, err := n.raft.Identity()
	if err != nil {
		return 0, fmt.Errorf("cluster: read the raft directory's store identity: %w", err)
	}
	var rafts storeIdentity
	if inRaft {
		if rafts, err = decodeIdentity("raft", raw); err != nil {
			return 0, err
		}
	}
	self := n.cfg.NodeID
	if inData && data.id != self {
		return 0, fmt.Errorf("cluster: data directory belongs to store %d, config says %d", data.id, self)
	}
	if inRaft && rafts.id != self {
		return 0, fmt.Errorf("cluster: raft directory belongs to store %d, config says %d", rafts.id, self)
	}
	held := false
	if inData != inRaft {
		if held, err = n.raft.HoldsRaftState(); err != nil {
			return 0, fmt.Errorf("cluster: read the raft directory: %w", err)
		}
	}
	switch {
	case inData && inRaft:
		if data != rafts {
			return 0, fmt.Errorf("cluster: data directory and raft directory hold different identities "+
				"(store %d incarnation %#x, store %d incarnation %#x); they are not one node's",
				data.id, data.incarnation, rafts.id, rafts.incarnation)
		}
		return data.incarnation, nil
	case inData && !held:
		return 0, fmt.Errorf("cluster: raft directory was re-created under store %d; give this node a new id", self)
	case inData:
		if err := n.raft.SetIdentity(data.encode()); err != nil {
			return 0, fmt.Errorf("cluster: write the raft directory's store identity: %w", err)
		}
		return data.incarnation, nil
	case inRaft && held:
		return 0, fmt.Errorf("cluster: data directory was re-created under store %d; give this node a new id", self)
	case inRaft:
		return rafts.incarnation, n.putDataIdentity(rafts)
	}
	id := storeIdentity{id: self}
	for id.incarnation == 0 {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, fmt.Errorf("cluster: draw an incarnation: %w", err)
		}
		id.incarnation = binary.BigEndian.Uint64(b[:])
	}
	if err := n.raft.SetIdentity(id.encode()); err != nil {
		return 0, fmt.Errorf("cluster: write the raft directory's store identity: %w", err)
	}
	return id.incarnation, n.putDataIdentity(id)
}

// dataIdentity reads the data store's identity record.
func (n *Node) dataIdentity() (storeIdentity, bool, error) {
	var v []byte
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		got, err := x.Get(kv.StoreIdentityKey())
		if errors.Is(err, kv.ErrNotFound) {
			return nil
		}
		v = append([]byte(nil), got...)
		return err
	})
	if err != nil {
		return storeIdentity{}, false, fmt.Errorf("cluster: read the data directory's store identity: %w", err)
	}
	if v == nil {
		return storeIdentity{}, false, nil
	}
	id, err := decodeIdentity("data", v)
	return id, err == nil, err
}

// putDataIdentity writes the data store's identity record and syncs it.
func (n *Node) putDataIdentity(id storeIdentity) error {
	if err := n.writeMeta([]kv.Op{{Key: kv.StoreIdentityKey(), Val: id.encode()}}); err != nil {
		return fmt.Errorf("cluster: write the data directory's store identity: %w", err)
	}
	if err := n.data.Sync(); err != nil {
		return fmt.Errorf("cluster: write the data directory's store identity: %w", err)
	}
	return nil
}

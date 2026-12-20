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
//     kept none): draw one and write both (the order is below);
//   - only the data store has it, and the raft store holds raft state:
//     the upgrade from the release that kept it in the data store alone,
//     or a write below cut short, so finish by writing it to the raft
//     store;
//   - only the data store has it, and the raft store holds nothing: the
//     raft directory was lost, so refuse;
//   - only the raft store has it, the raft store holds nothing else and
//     the data store holds nothing at all: a first open cut short between
//     the two writes, before any group ran, so finish by writing it to the
//     data store; and if the data store holds anything, it is not that
//     store's data directory, so refuse;
//   - only the raft store has it, and it holds raft state: the data
//     directory was lost, so refuse;
//   - both have it, and they differ: two nodes' directories, so refuse.
//
// The order of the two first writes is chosen so that a crash between
// them lands in a case that finishes. A raft store holding raft state
// (an upgrade) has the data store written first: a lone data store record
// over raft state finishes. An empty one has the raft store written first:
// a lone raft store record over empty stores finishes, where a lone data
// store record over an empty raft store would be a lost raft directory.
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
	if inData && inRaft {
		if data != rafts {
			return 0, fmt.Errorf("cluster: data directory and raft directory hold different identities "+
				"(store %d incarnation %#x, store %d incarnation %#x); they are not one node's",
				data.id, data.incarnation, rafts.id, rafts.incarnation)
		}
		return data.incarnation, nil
	}
	held, err := n.raft.HoldsRaftState()
	if err != nil {
		return 0, fmt.Errorf("cluster: read the raft directory: %w", err)
	}
	lostData := fmt.Errorf("cluster: data directory was re-created under store %d; "+
		"give this node a new id, or restore the matching directory", self)
	switch {
	case inData && !held:
		return 0, fmt.Errorf("cluster: raft directory was re-created under store %d; "+
			"give this node a new id, or restore the matching directory", self)
	case inData:
		return data.incarnation, n.putRaftIdentity(data)
	case inRaft && held:
		return 0, lostData
	case inRaft:
		empty, err := n.dataEmpty()
		if err != nil {
			return 0, err
		}
		if !empty {
			// Not a lost data directory: this one holds data, under no
			// identity, beside a raft directory that never ran a group.
			return 0, fmt.Errorf("cluster: data directory does not belong to the raft directory's store %d "+
				"(it holds data, and that raft directory has never run); "+
				"restore the matching directory, or give this node a new id", self)
		}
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
	first, second := n.putRaftIdentity, n.putDataIdentity
	if held {
		first, second = second, first
	}
	if err := first(id); err != nil {
		return 0, err
	}
	if hook := n.cfg.IdentityWriteHook; hook != nil {
		if err := hook(); err != nil {
			return 0, err
		}
	}
	return id.incarnation, second(id)
}

// putRaftIdentity writes the raft store's identity record, synced.
func (n *Node) putRaftIdentity(id storeIdentity) error {
	if err := n.raft.SetIdentity(id.encode()); err != nil {
		return fmt.Errorf("cluster: write the raft directory's store identity: %w", err)
	}
	return nil
}

// dataEmpty reports whether the data store holds no key at all.
func (n *Node) dataEmpty() (bool, error) {
	errFound := errors.New("found")
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(_, _ []byte) error { return errFound })
	})
	if errors.Is(err, errFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cluster: read the data directory: %w", err)
	}
	return true, nil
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

package cluster

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"

	"triegraph/internal/kv"
)

// loadIdentity reads this data directory's store identity, writing one on
// the directory's first open: the configured node id and a random,
// non-zero incarnation. It returns the incarnation, which every heartbeat
// carries.
//
// A directory created for another store id is refused: its raft state
// and rows would speak for a store they never belonged to. And because a
// wiped directory gets a new incarnation, PD can tell it from a restart
// and refuse it under the old id, whose votes it has lost.
//
// Written like a replica record -- above every version the store holds,
// then synced -- so a managed store's reads see it and a crash cannot
// lose it.
func (n *Node) loadIdentity() (uint64, error) {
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
		return 0, fmt.Errorf("cluster: read the store identity: %w", err)
	}
	if v != nil {
		if len(v) != 16 {
			return 0, fmt.Errorf("cluster: the store identity is %d bytes, want 16", len(v))
		}
		if id := binary.BigEndian.Uint64(v); id != n.cfg.NodeID {
			return 0, fmt.Errorf("cluster: data directory belongs to store %d, config says %d", id, n.cfg.NodeID)
		}
		return binary.BigEndian.Uint64(v[8:]), nil
	}
	var inc uint64
	for inc == 0 {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, fmt.Errorf("cluster: draw an incarnation: %w", err)
		}
		inc = binary.BigEndian.Uint64(b[:])
	}
	val := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, n.cfg.NodeID), inc)
	if err := n.writeMeta([]kv.Op{{Key: kv.StoreIdentityKey(), Val: val}}); err != nil {
		return 0, fmt.Errorf("cluster: write the store identity: %w", err)
	}
	if err := n.data.Sync(); err != nil {
		return 0, fmt.Errorf("cluster: write the store identity: %w", err)
	}
	return inc, nil
}

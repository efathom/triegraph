package raftdb

import (
	"bytes"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// Identity reads the node identity record; false when there is none.
func (d *DB) Identity() ([]byte, bool, error) {
	var v []byte
	err := d.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(IdentityKey())
		if err != nil {
			return err
		}
		v, err = item.ValueCopy(nil)
		return err
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, false, nil
	}
	return v, err == nil, err
}

// SetIdentity writes the node identity record, synced as every write
// here is.
func (d *DB) SetIdentity(v []byte) error {
	s := &Storage{db: d.db, drop: d.drop, group: identityGroup}
	return s.put(IdentityKey(), v)
}

// HoldsRaftState reports whether the store holds anything but the
// identity: a HardState, an entry, any group's key. A node whose data
// store knows its identity and whose raft store holds nothing at all lost
// its raft store, and with it every vote and commit it recorded.
func (d *DB) HoldsRaftState() (bool, error) {
	held := false
	err := d.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if !bytes.Equal(it.Item().Key(), IdentityKey()) {
				held = true
				return nil
			}
		}
		return nil
	})
	return held, err
}

// HoldsGroup reports whether the store holds any key of group: its log,
// its HardState, or any record of it.
func (d *DB) HoldsGroup(group uint64) (bool, error) {
	held := false
	err := d.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = GroupPrefix(group)
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		held = it.Valid()
		return nil
	})
	return held, err
}

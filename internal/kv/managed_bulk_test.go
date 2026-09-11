package kv

import (
	"errors"
	"testing"
)

// Whether Badger's DropPrefix works on a managed DB at all. kv refuses it
// with ErrManaged; this checks whether that guard is protecting against
// something or is merely conservative.
func TestBadgerDropPrefixOnAManagedDB(t *testing.T) {
	s, err := Open(Options{InMemory: true, Managed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	key := VertexPropKey(1, 7, 1)
	if err := s.ApplyOpsAt(10, []Op{{Key: key, Val: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	s.dropMu.Lock()
	err = s.db.DropPrefix(PartitionPrefix(1))
	s.dropMu.Unlock()
	if err != nil {
		t.Fatalf("Badger's DropPrefix on a managed DB: %v", err)
	}
	err = s.ViewAt(0, func(x *Txn) error { _, err := x.Get(key); return err })
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("after DropPrefix the key is still readable (err=%v)", err)
	}
}

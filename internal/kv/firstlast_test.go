package kv

import (
	"bytes"
	"testing"
)

// The first and last keys under a prefix, and nothing from the
// neighbouring prefixes on either side.
func TestFirstAndLastKeys(t *testing.T) {
	s := openTestStore(t)
	var ops []Op
	for _, pid := range []uint32{1, 2, 3} {
		for _, vid := range []uint64{7, 40, 1 << 40} {
			ops = append(ops, Op{Key: VertexStubKey(pid, vid+uint64(pid))})
		}
	}
	ops = append(ops, Op{Key: VertexStubKey(4, ^uint64(0))})
	if err := s.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	check := func(pid uint32, want bool, lo, hi uint64) {
		t.Helper()
		err := s.ViewAt(0, func(x *Txn) error {
			first, last, ok, err := x.FirstAndLastKeys(VertexStubKey(pid, 0)[:HdrLen])
			if err != nil {
				return err
			}
			if ok != want {
				t.Fatalf("partition %d: ok = %v, want %v", pid, ok, want)
			}
			if ok && (!bytes.Equal(first, VertexStubKey(pid, lo)) || !bytes.Equal(last, VertexStubKey(pid, hi))) {
				t.Errorf("partition %d: first %x last %x, want vids %d and %d", pid, first, last, lo, hi)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check(2, true, 9, 1<<40+2)
	check(1, true, 8, 1<<40+1)
	check(4, true, ^uint64(0), ^uint64(0))
	check(5, false, 0, 0)
}

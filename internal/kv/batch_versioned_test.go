package kv

import (
	"encoding/binary"
	"errors"
	"testing"
)

func smallManagedStore(t *testing.T) *Store {
	t.Helper()
	// 1 MiB memtable: Badger's single-transaction limit is 15% of it.
	s, err := Open(Options{Dir: t.TempDir(), Managed: true, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func present(t *testing.T, s *Store, ts uint64, key []byte) (string, bool) {
	t.Helper()
	var (
		v     []byte
		found bool
	)
	if err := s.ViewAt(ts, func(x *Txn) error {
		got, err := x.Get(key)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		v, found = got, err == nil
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return string(v), found
}

func TestApplyOpsVersionsFirstLandsEachVersionAndTheRestLast(t *testing.T) {
	s := smallManagedStore(t)
	ops := []Op{
		{Key: []byte("row"), Val: []byte("r"), Version: 10},
		{Key: []byte("c"), Val: []byte("1")},
		{Key: []byte("c"), Val: []byte("3")}, // the last write of a key wins
		{Key: []byte("applied"), Val: []byte("a")},
	}
	if err := s.ApplyOpsVersionsFirst(20, ops); err != nil {
		t.Fatal(err)
	}
	if _, ok := present(t, s, 9, []byte("row")); ok {
		t.Error("row visible below its version")
	}
	if v, ok := present(t, s, 10, []byte("row")); !ok || v != "r" {
		t.Errorf("row at its version = %q,%v", v, ok)
	}
	if _, ok := present(t, s, 19, []byte("c")); ok {
		t.Error("unversioned op visible below the batch timestamp")
	}
	if v, ok := present(t, s, 20, []byte("c")); !ok || v != "3" {
		t.Errorf("counter at the batch timestamp = %q,%v, want the last write", v, ok)
	}
}

// Over Badger's single-transaction limit the apply refuses, landing
// nothing: it never splits the batch into several commits.
func TestApplyOpsVersionsFirstRefusesRatherThanSplits(t *testing.T) {
	s := smallManagedStore(t)
	var ops []Op
	for i := range 20_000 {
		k := binary.BigEndian.AppendUint32([]byte("row"), uint32(i))
		ops = append(ops, Op{Key: k, Val: []byte("v"), Version: 10})
	}
	ops = append(ops, Op{Key: []byte("applied"), Val: []byte("a")})
	err := s.ApplyOpsVersionsFirst(20, ops)
	if !errors.Is(err, ErrTxnTooBig) {
		t.Fatalf("over-limit apply = %v, want ErrTxnTooBig", err)
	}
	for _, k := range [][]byte{ops[0].Key, ops[len(ops)-2].Key, []byte("applied")} {
		if _, ok := present(t, s, 0, k); ok {
			t.Errorf("%q landed from a refused batch", k)
		}
	}
	// The limit is per commit, so a batch whose unversioned part is over it
	// is refused before its versioned part lands, too.
	ops = []Op{{Key: []byte("row"), Val: []byte("r"), Version: 10}}
	for i := range 20_000 {
		ops = append(ops, Op{Key: binary.BigEndian.AppendUint32([]byte("c"), uint32(i)), Val: []byte("1")})
	}
	if err := s.ApplyOpsVersionsFirst(20, ops); !errors.Is(err, ErrTxnTooBig) {
		t.Fatalf("over-limit apply = %v, want ErrTxnTooBig", err)
	}
	if _, ok := present(t, s, 0, []byte("row")); ok {
		t.Error("the versioned part landed from a refused batch")
	}
}

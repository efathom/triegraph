package kv

import (
	"fmt"
	"math"
	"testing"
)

// A versioned write large enough to commit in many pieces, each key's
// tombstone listed before the value it deletes, with every version already
// below the discard point: the store flushes and compacts while the pieces
// land. No deleted key may come back.
func TestAVersionedWriteInPiecesLeavesDeletedKeysDeleted(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 100 MiB")
	}
	s, err := Open(Options{Dir: t.TempDir(), Managed: true, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.SetDiscardBelow(math.MaxUint64 - 1)
	pad := make([]byte, 512)
	for round := 0; round < 20; round++ {
		var ops []Op
		for i := 0; i < 10000; i++ {
			k := []byte(fmt.Sprintf("dead-%02d-%05d", round, i))
			ops = append(ops,
				Op{Key: k, Delete: true, Version: 200},
				Op{Key: k, Val: pad, Version: 100})
		}
		if err := s.ApplyVersionedOps(ops); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	if err := s.ViewAt(math.MaxUint64, func(x *Txn) error {
		return x.ScanPrefix([]byte("dead-"), func(_, _ []byte) error { n++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	if n > 0 {
		t.Errorf("%d deleted keys are visible again", n)
	}
}

//go:build chaos

package chaos

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"triegraph/internal/kv"
)

func writeStore(t *testing.T, dir string, rows map[string]string, applied uint64) {
	t.Helper()
	s, err := kv.Open(kv.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		for k, v := range rows {
			if err := x.Set([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		return x.Set(kv.AppliedIndexKey(1), binary.BigEndian.AppendUint64(nil, applied))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// Two replicas holding the same rows at the same applied index agree.
func TestIdenticalReplicasAgree(t *testing.T) {
	base := t.TempDir()
	rows := map[string]string{"\x00\x00\x00\x01\x04a": "1", "\x00\x00\x00\x01\x04b": "2"}
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	writeStore(t, a, rows, 10)
	writeStore(t, b, rows, 10)

	da, err := StoreDigest(a, 1)
	if err != nil {
		t.Fatal(err)
	}
	db, err := StoreDigest(b, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := CompareReplicas(map[uint64]Digest{1: da, 2: db}); err != nil {
		t.Errorf("identical replicas reported divergent: %v", err)
	}
}

// THE CHECK: one differing byte at the same applied index is divergence,
// and it must be caught. This is what Raft promises and what a fault could
// break.
func TestDifferingReplicasDiverge(t *testing.T) {
	base := t.TempDir()
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	writeStore(t, a, map[string]string{"\x00\x00\x00\x01\x04a": "1"}, 10)
	writeStore(t, b, map[string]string{"\x00\x00\x00\x01\x04a": "2"}, 10)

	da, _ := StoreDigest(a, 1)
	db, _ := StoreDigest(b, 1)
	if err := CompareReplicas(map[uint64]Digest{1: da, 2: db}); err == nil {
		t.Fatal("two replicas holding different values at the same applied index " +
			"were reported as agreeing")
	}
}

// A replica that is merely BEHIND is not divergent. Two nodes at different
// applied indexes hold different bytes and neither is wrong — flagging that
// would make every run fail for a reason that is not a bug.
//
// Three replicas, because with only two the case is indistinguishable from
// "nothing comparable" — see the test below.
func TestALaggingReplicaIsNotDivergence(t *testing.T) {
	base := t.TempDir()
	rows := map[string]string{"\x00\x00\x00\x01\x04a": "1", "\x00\x00\x00\x01\x04b": "2"}
	a, b, lag := filepath.Join(base, "a"), filepath.Join(base, "b"), filepath.Join(base, "lag")
	writeStore(t, a, rows, 10)
	writeStore(t, b, rows, 10)
	writeStore(t, lag, map[string]string{"\x00\x00\x00\x01\x04a": "1"}, 7)

	da, _ := StoreDigest(a, 1)
	db, _ := StoreDigest(b, 1)
	dl, _ := StoreDigest(lag, 1)
	if dl.Applied == da.Applied {
		t.Fatal("fixture is wrong: the lagging replica should be at a lower index")
	}
	if err := CompareReplicas(map[uint64]Digest{1: da, 2: db, 3: dl}); err != nil {
		t.Errorf("a lagging replica was reported as divergent: %v", err)
	}
}

// If NOTHING agrees — every replica at a different index — the comparison
// proved nothing and must say so rather than passing silently.
func TestNoComparableReplicasIsAnError(t *testing.T) {
	base := t.TempDir()
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	writeStore(t, a, map[string]string{"\x00\x00\x00\x01\x04a": "1"}, 10)
	writeStore(t, b, map[string]string{"\x00\x00\x00\x01\x04a": "1"}, 7)

	da, _ := StoreDigest(a, 1)
	db, _ := StoreDigest(b, 1)
	if err := CompareReplicas(map[uint64]Digest{1: da, 2: db}); err == nil {
		t.Error("two replicas at different indexes were reported as verified; " +
			"nothing was actually compared")
	}
}

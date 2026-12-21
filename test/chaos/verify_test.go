//go:build chaos

package chaos

import (
	"encoding/binary"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/txn"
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

// DumpKey has to work on the one run in seven that fails, so it is checked
// here rather than discovered there.
func TestDumpKeyReportsWhatAKeyHolds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "n1")
	s, err := kv.Open(kv.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	key := AccountKey(1)
	// A committed version, then a live lock on top of it — the two states a
	// stuck account can be in.
	if err := s.Update(func(x *kv.Txn) error {
		return txn.Prewrite(x, 1, []txn.Mutation{{Key: key, Value: encodeBalance(1000), Kind: txn.KindPut}},
			key, 100, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		return txn.CommitKeys(x, 1, [][]byte{key}, 100, 200)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		return txn.Prewrite(x, 1, []txn.Mutation{{Key: key, Value: encodeBalance(994), Kind: txn.KindPut}},
			key, 300, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := DumpKey(dir, 1, key, 8)
	if err != nil {
		t.Fatal(err)
	}
	if !st.Locked || st.Lock.StartTS != 300 {
		t.Errorf("lock = %v (start_ts %d), want the pending transaction 300",
			st.Locked, st.Lock.StartTS)
	}
	if len(st.Versions) != 1 {
		t.Fatalf("%d write records, want 1: %s", len(st.Versions), st)
	}
	v := st.Versions[0]
	if v.CommitTS != 200 || v.StartTS != 100 || !v.HasData || v.Value != 1000 {
		t.Errorf("version = %+v, want commit 200 / start 100 / present / 1000", v)
	}
	t.Logf("rendered as:\n  %s", st)

	// And a key that lives in another partition reports nothing, which is
	// what dumpAccounts uses to decide which partition to print.
	if other, err := DumpKey(dir, 2, key, 8); err != nil {
		t.Fatal(err)
	} else if other.Locked || len(other.Versions) != 0 {
		t.Errorf("partition 2 reported state for a partition 1 key: %s", other)
	}
}

// A divergence is explained key by key: the one key only B holds is listed,
// and the keys both hold alike are not.
func TestDiffReplicasListsTheKeyThatDiffers(t *testing.T) {
	base := t.TempDir()
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	writeStore(t, a, map[string]string{"\x00\x00\x00\x01\x04a": "1"}, 10)
	writeStore(t, b, map[string]string{"\x00\x00\x00\x01\x04a": "1", "\x00\x00\x00\x01\x04b": "2"}, 10)
	lines, err := DiffReplicas(a, b, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "000000010462") {
		t.Fatalf("diff = %q, want the one key only B holds", lines)
	}
}

// A key whose current value differs is listed before keys that differ only
// in older versions, which each store's garbage collection trims on its
// own schedule.
func TestDiffReplicasListsACurrentDifferenceFirst(t *testing.T) {
	base := t.TempDir()
	write := func(dir string, ops []kv.Op) {
		if err := kv.MarkMode(dir, true); err != nil {
			t.Fatal(err)
		}
		s, err := kv.Open(kv.Options{Dir: dir, Managed: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.ApplyVersionedOps(ops); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	old := "\x00\x00\x00\x01\x04a" // differs in history only
	cur := "\x00\x00\x00\x01\x04z" // differs in its current value
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	write(a, []kv.Op{
		{Key: []byte(old), Val: []byte("1"), Version: 5}, {Key: []byte(old), Val: []byte("2"), Version: 9},
	})
	write(b, []kv.Op{
		{Key: []byte(old), Val: []byte("2"), Version: 9},
		{Key: []byte(cur), Val: []byte("3"), Version: 9},
	})
	lines, err := DiffReplicas(a, b, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 || !strings.Contains(lines[0], "00000001047a") {
		t.Fatalf("diff = %q, want the key whose current value differs first", lines)
	}
}

// The replace fault's outcome is judged from PD's directory: the new node
// votes in every partition and the lost one is in none, not even as a
// learner, and no add is left half done.
func TestRepairedOntoNeedsEveryPartitionOnTheNewNode(t *testing.T) {
	dir := func(parts ...pd.PartitionMeta) *pd.Directory {
		d := pd.NewDirectory()
		for _, p := range parts {
			d.Partitions[p.ID] = p
		}
		return d
	}
	for _, c := range []struct {
		name string
		d    *pd.Directory
		want bool
	}{
		{"repaired", dir(pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2, 7}}, pd.PartitionMeta{ID: 2, Voters: []uint64{7, 1, 2}}), true},
		{"one partition left", dir(pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2, 7}}, pd.PartitionMeta{ID: 2, Voters: []uint64{1, 2, 3}}), false},
		{"old still votes", dir(pd.PartitionMeta{ID: 1, Voters: []uint64{1, 3, 7}}), false},
		{"old a learner", dir(pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2, 7}, Learners: []uint64{3}}), false},
		{"new only a learner", dir(pd.PartitionMeta{ID: 1, Voters: []uint64{1, 2}, Learners: []uint64{7}}), false},
		{"no partitions", dir(), false},
	} {
		if got, why := repairedOnto(c.d, 3, 7); got != c.want {
			t.Errorf("%s: repairedOnto = %v (%s), want %v", c.name, got, why, c.want)
		}
	}
}

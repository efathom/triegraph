package txn

import (
	"errors"
	"testing"

	"triegraph/internal/kv"
)

func commitAt(t *testing.T, s *kv.Store, key, val string, startTS, commitTS uint64) {
	t.Helper()
	if err := s.Update(func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put(key, val)}, []byte(key), startTS, 3000); err != nil {
			return err
		}
		return CommitKeys(x, 1, [][]byte{[]byte(key)}, startTS, commitTS)
	}); err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, s *kv.Store, key string, readTS uint64) ([]byte, bool, error) {
	t.Helper()
	var (
		val   []byte
		found bool
		gerr  error
	)
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		val, found, gerr = Get(x, 1, []byte(key), readTS)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return val, found, gerr
}

// The snapshot property: a read sees the newest version committed at or
// below its timestamp, and nothing newer.
func TestGetSeesItsSnapshot(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "k", "v1", 100, 200)
	commitAt(t, s, "k", "v2", 300, 400)

	for _, c := range []struct {
		readTS uint64
		want   string
		found  bool
	}{
		{150, "", false},
		{200, "v1", true},
		{399, "v1", true},
		{400, "v2", true},
		{^uint64(0), "v2", true},
	} {
		val, found, err := get(t, s, "k", c.readTS)
		if err != nil {
			t.Fatalf("read at %d: %v", c.readTS, err)
		}
		if found != c.found || (found && string(val) != c.want) {
			t.Errorf("read at %d = %q,%v; want %q,%v", c.readTS, val, found, c.want, c.found)
		}
	}
}

func TestGetSurfacesAnInDoubtLock(t *testing.T) {
	s := testStore(t)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v")}, []byte("primary"), 100, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err := get(t, s, "k", 200)
	l, key, ok := IsLocked(err)
	if !ok {
		t.Fatalf("read over a lock = %v, want an in-doubt signal", err)
	}
	if l.StartTS != 100 || string(l.Primary) != "primary" || string(key) != "k" {
		t.Errorf("in-doubt signal carries lock %+v for key %q", l, key)
	}
}

// A lock ABOVE the read timestamp cannot affect the snapshot.
func TestGetIgnoresALockAboveTheSnapshot(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "k", "v1", 100, 200)
	if err := s.Update(func(x *kv.Txn) error {
		return Prewrite(x, 1, []Mutation{put("k", "v2")}, []byte("k"), 500, 3000)
	}); err != nil {
		t.Fatal(err)
	}
	val, found, err := get(t, s, "k", 300)
	if err != nil {
		t.Fatalf("a lock started after the snapshot blocked the read: %v", err)
	}
	if !found || string(val) != "v1" {
		t.Errorf("read = %q,%v; want v1", val, found)
	}
}

// An aborted write is a hole: the read continues past it.
func TestGetSkipsARolledBackVersion(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "k", "v1", 100, 200)
	if err := s.Update(func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{put("k", "doomed")}, []byte("k"), 300, 3000); err != nil {
			return err
		}
		return RollbackKeys(x, 1, [][]byte{[]byte("k")}, 300)
	}); err != nil {
		t.Fatal(err)
	}
	val, found, err := get(t, s, "k", 400)
	if err != nil {
		t.Fatal(err)
	}
	if !found || string(val) != "v1" {
		t.Errorf("read = %q,%v; want v1 — a rolled-back write must be invisible", val, found)
	}
}

// A committed delete is a tombstone: the key is gone, not stale.
func TestGetHonoursACommittedDelete(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "k", "v1", 100, 200)
	if err := s.Update(func(x *kv.Txn) error {
		if err := Prewrite(x, 1, []Mutation{{Key: []byte("k"), Kind: KindDelete}},
			[]byte("k"), 300, 3000); err != nil {
			return err
		}
		return CommitKeys(x, 1, [][]byte{[]byte("k")}, 300, 400)
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := get(t, s, "k", 500); err != nil || found {
		t.Errorf("read after a committed delete = found %v, %v; want gone", found, err)
	}
	if val, found, _ := get(t, s, "k", 300); !found || string(val) != "v1" {
		t.Errorf("read below the delete = %q,%v; want v1", val, found)
	}
}

// A commit record whose version is missing is corruption, not a miss.
func TestGetReportsAMissingVersion(t *testing.T) {
	s := testStore(t)
	commitAt(t, s, "k", "v1", 100, 200)
	if err := s.Update(func(x *kv.Txn) error {
		return x.Delete(kv.DataKey(1, []byte("k"), 100))
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := get(t, s, "k", 300); err == nil {
		t.Error("a commit record with no version read as a clean miss")
	}
}

func TestIsLockedIgnoresOtherErrors(t *testing.T) {
	if _, _, ok := IsLocked(nil); ok {
		t.Error("nil reported as locked")
	}
	if _, _, ok := IsLocked(errors.New("boom")); ok {
		t.Error("an unrelated error reported as locked")
	}
}

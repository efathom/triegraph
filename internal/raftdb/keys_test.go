package raftdb

import (
	"bytes"
	"testing"
)

// Entry keys must sort in index order within a group, because Entries(lo, hi)
// is a prefix range scan. Big-endian encoding is what makes lexicographic byte
// order equal numeric order.
func TestEntryKeysSortByIndex(t *testing.T) {
	var prev []byte
	for i := uint64(1); i < 300; i++ {
		k := EntryKey(7, i)
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("EntryKey(7, %d) does not sort after %d", i, i-1)
		}
		prev = k
	}
}

// A group's keys must not collide with its neighbours', or one partition's
// log truncation deletes another's entries.
func TestGroupsAreDisjoint(t *testing.T) {
	a, b := GroupPrefix(1), GroupPrefix(2)
	if bytes.HasPrefix(a, b) || bytes.HasPrefix(b, a) {
		t.Fatal("group prefixes overlap")
	}
	if !bytes.HasPrefix(EntryKey(1, 5), a) {
		t.Error("EntryKey(1, ...) is not under GroupPrefix(1)")
	}
	if bytes.HasPrefix(EntryKey(2, 5), a) {
		t.Error("EntryKey(2, ...) is under GroupPrefix(1)")
	}
}

// The singleton keys must be distinct from each other and from any entry key,
// so a scan of the entry range never returns state records.
func TestSingletonKeysAreDistinct(t *testing.T) {
	keys := map[string]string{
		"hardstate": string(HardStateKey(3)),
		"confstate": string(ConfStateKey(3)),
		"applied":   string(AppliedKey(3)),
		"trunc":     string(TruncKey(3)),
		"snapshot":  string(SnapshotKey(3)),
	}
	seen := map[string]string{}
	for name, k := range keys {
		if other, dup := seen[k]; dup {
			t.Errorf("%s and %s encode to the same key", name, other)
		}
		seen[k] = name
	}
	prefix := EntryPrefix(3)
	for name, k := range keys {
		if bytes.HasPrefix([]byte(k), prefix) {
			t.Errorf("%s falls inside the entry range", name)
		}
	}
}

func TestParseEntryIndexRoundTrips(t *testing.T) {
	for _, i := range []uint64{1, 2, 255, 256, 1 << 32, ^uint64(0)} {
		got, ok := ParseEntryIndex(EntryKey(9, i))
		if !ok || got != i {
			t.Errorf("ParseEntryIndex(EntryKey(9, %d)) = %d, %v", i, got, ok)
		}
	}
	if _, ok := ParseEntryIndex(HardStateKey(9)); ok {
		t.Error("a hard-state key parsed as an entry key")
	}
	if _, ok := ParseEntryIndex([]byte{1, 2, 3}); ok {
		t.Error("a short key parsed as an entry key")
	}
}

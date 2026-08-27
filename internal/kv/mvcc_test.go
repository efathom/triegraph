package kv

import (
	"bytes"
	"testing"
)

// THE ordering property. A read seeks forward to userkey|^read_ts and takes
// the first hit; that only works if higher timestamps sort earlier.
func TestVersionsSortNewestFirst(t *testing.T) {
	user := VertexStubKey(1, 42)
	var prev []byte
	for _, ts := range []uint64{500, 400, 300, 200, 100} {
		k := DataKey(1, user, ts)
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("version at ts=%d does not sort after the newer one; "+
				"a read would return a stale version", ts)
		}
		prev = k
	}
}

// Every family must be distinguishable, and none may collide with the
// direct (non-versioned) keyspace.
func TestTxnFamiliesAreDisjoint(t *testing.T) {
	user := VertexStubKey(1, 42)
	keys := map[string][]byte{
		"data":  DataKey(1, user, 100),
		"lock":  LockKey(1, user),
		"write": WriteKey(1, user, 100),
	}
	seen := map[string]string{}
	for name, k := range keys {
		if other, dup := seen[string(k)]; dup {
			t.Errorf("%s and %s encode to the same key", name, other)
		}
		seen[string(k)] = name
		if PartitionOf(k) != 1 {
			t.Errorf("%s is not under partition 1", name)
		}
		if Tag(k[PIDLen]) == TagVertexStub {
			t.Errorf("%s collides with the direct keyspace", name)
		}
	}
}

// A transactional row belongs to the vertex its USER key belongs to.
// Without this, a split would leave a vertex's locks and versions behind.
func TestTxnRowsAreOwnedByTheirUserKeysVertex(t *testing.T) {
	const vid = uint64(4242)
	user := VertexStubKey(1, vid)
	for name, k := range map[string][]byte{
		"data":  DataKey(1, user, 100),
		"lock":  LockKey(1, user),
		"write": WriteKey(1, user, 100),
	} {
		got, ok := OwnerVID(k)
		if !ok {
			t.Errorf("%s row reports no owning vertex; a split would strand it", name)
			continue
		}
		if got != vid {
			t.Errorf("%s row is owned by vertex %d, want %d", name, got, vid)
		}
	}
}

func TestParseVersionedKeyRoundTrips(t *testing.T) {
	user := AdjOutKey(1, 7, 3, 9, 0)
	for _, ts := range []uint64{1, 1 << 20, ^uint64(0) - 1} {
		k := DataKey(1, user, ts)
		gotUser, gotTS, ok := ParseVersionedKey(k)
		if !ok {
			t.Fatalf("ParseVersionedKey failed for ts=%d", ts)
		}
		if gotTS != ts {
			t.Errorf("ts round-tripped to %d, want %d", gotTS, ts)
		}
		if !bytes.Equal(gotUser, user) {
			t.Errorf("user key round-tripped to %x, want %x", gotUser, user)
		}
	}
	if _, _, ok := ParseVersionedKey(LockKey(1, user)); ok {
		t.Error("a lock key parsed as a versioned key; locks carry no timestamp")
	}
	if _, _, ok := ParseVersionedKey([]byte{1, 2}); ok {
		t.Error("a short key parsed as a versioned key")
	}
}

// The scan prefix must cover every version of one user key and nothing else.
func TestDataPrefixIsolatesOneUserKey(t *testing.T) {
	a := VertexStubKey(1, 10)
	b := VertexStubKey(1, 11)
	pa := DataPrefix(1, a)
	if !bytes.HasPrefix(DataKey(1, a, 999), pa) {
		t.Error("a version of the key is not under its own prefix")
	}
	if bytes.HasPrefix(DataKey(1, b, 999), pa) {
		t.Error("another key's version is under this key's prefix")
	}
}

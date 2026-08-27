package kv

import (
	"bytes"
	"testing"
)

// Every row that belongs to a vertex must report that vertex.
func TestOwnerVIDCoversEveryVertexTag(t *testing.T) {
	const pid = 7
	const vid = uint64(0x1122334455667788)
	for _, c := range []struct {
		name string
		key  []byte
	}{
		{"adjacency-out (src)", AdjOutKey(pid, vid, 3, 99, 0)},
		{"adjacency-in (dst)", AdjInKey(pid, vid, 3, 99, 0)},
		{"vertex prop", VertexPropKey(pid, vid, 5)},
		{"vertex stub", VertexStubKey(pid, vid)},
		{"replica dir", ReplicaDirKey(pid, vid)},
		{"label index", LabelIndexKey(pid, 2, vid)},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := OwnerVID(c.key)
			if !ok {
				t.Fatal("OwnerVID reported no owner; its rows would be left behind by a split")
			}
			if got != vid {
				t.Errorf("OwnerVID = %#x, want %#x", got, vid)
			}
		})
	}
}

// An in-edge is owned by its DST, not its src. Cutting on src is the spec
// sketch's mistake: it scatters a moved vertex's in-edges across both halves.
func TestInEdgeIsOwnedByItsDestination(t *testing.T) {
	k := AdjInKey(7, 100, 3, 200, 0) // dst=100, src=200
	got, ok := OwnerVID(k)
	if !ok || got != 100 {
		t.Errorf("OwnerVID(AdjInKey(dst=100, src=200)) = %d, %v; want 100", got, ok)
	}
}

// Per-partition singletons belong to no vertex and must never be moved.
func TestPartitionSingletonsHaveNoOwner(t *testing.T) {
	for _, c := range []struct {
		name string
		key  []byte
	}{
		{"apply state", AppliedIndexKey(1)},
		{"next vertex id", NextVertexIDKey(1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, ok := OwnerVID(c.key); ok {
				t.Error("a per-partition key claimed a vertex owner; a split would move it")
			}
		})
	}
}

func TestRangeScannableSeparatesPrefixTagsFromIndexTags(t *testing.T) {
	for _, tg := range []Tag{TagAdjOut, TagAdjIn, TagVertexProp, TagVertexStub, TagReplicaDir} {
		if !RangeScannable(tg) {
			t.Errorf("tag %#x has its vid at a fixed offset and should be range-scannable", tg)
		}
	}
	for _, tg := range []Tag{TagLabelIndex, TagPropIndex} {
		if RangeScannable(tg) {
			t.Errorf("tag %#x has its vid at the END of the key; a range scan by vid would be wrong", tg)
		}
	}
}

func TestRewritePIDChangesOnlyThePrefix(t *testing.T) {
	src := AdjOutKey(1, 42, 3, 99, 7)
	dst := RewritePID(src, 2)

	if !bytes.Equal(dst, AdjOutKey(2, 42, 3, 99, 7)) {
		t.Fatalf("RewritePID produced %x, want %x", dst, AdjOutKey(2, 42, 3, 99, 7))
	}
	if bytes.Equal(src, dst) {
		t.Error("RewritePID mutated nothing")
	}
	// And it must not alias: a split rewrites keys inside a scan whose
	// buffers the iterator reuses.
	src[5] = 0xFF
	if dst[5] == 0xFF {
		t.Error("RewritePID returned a slice aliasing its input")
	}
}

func TestOwnerVIDRejectsShortKeys(t *testing.T) {
	for _, k := range [][]byte{nil, {}, {1, 2, 3}, make([]byte, HdrLen)} {
		if _, ok := OwnerVID(k); ok {
			t.Errorf("a %d-byte key claimed an owner", len(k))
		}
	}
}

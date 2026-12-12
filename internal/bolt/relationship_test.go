package bolt

import (
	"bytes"
	"testing"

	"triegraph/internal/exec"
)

// A Relationship packs as PackStream structure 'R' with the Bolt 4 field
// order: id, start node id, end node id, type, properties.
func TestARelationshipPacksAsStructureR(t *testing.T) {
	var p Packer
	r := Relationship{ID: 5, StartID: 1, EndID: 2, Type: "KNOWS", Props: map[string]any{"since": int64(1)}}
	if err := p.WriteValue(r); err != nil {
		t.Fatal(err)
	}
	sig, fields, err := NewUnpacker(bytes.NewReader(p.Bytes())).ReadStruct()
	if err != nil {
		t.Fatal(err)
	}
	if sig != 0x52 || len(fields) != 5 {
		t.Fatalf("sig %#x, %d fields; want 0x52, 5", sig, len(fields))
	}
	if fields[0] != int64(5) || fields[1] != int64(1) || fields[2] != int64(2) || fields[3] != "KNOWS" {
		t.Fatalf("fields = %v", fields)
	}
	if m, ok := fields[4].(map[string]any); !ok || m["since"] != int64(1) {
		t.Fatalf("properties = %#v", fields[4])
	}
}

// Without a catalog to name it, an edge value still reaches the wire as a
// Relationship: its identity is in the value itself.
func TestValueOfAnEdgeIsARelationship(t *testing.T) {
	ref := exec.EdgeRef{Src: 3, Dst: 4, EType: 2, Seq: 9}
	v := ValueOf(exec.Edge(ref))
	r, ok := v.(Relationship)
	if !ok || r.ID != RelationshipID(ref) || r.StartID != 3 || r.EndID != 4 {
		t.Fatalf("ValueOf(edge) = %#v", v)
	}
}

// A relationship id is derived from the whole identity, so edges that
// share a sequence number (every edge written before edges had one has
// seq 0) still get distinct ids. Ids are non-negative, as drivers expect.
func TestRelationshipIDsDifferPerEdge(t *testing.T) {
	seen := map[int64]exec.EdgeRef{}
	for src := uint64(0); src < 50; src++ {
		for dst := uint64(0); dst < 50; dst++ {
			ref := exec.EdgeRef{Src: src, Dst: dst, EType: 1}
			id := RelationshipID(ref)
			if id < 0 {
				t.Fatalf("id %d for %+v is negative", id, ref)
			}
			if prev, dup := seen[id]; dup {
				t.Fatalf("%+v and %+v share id %d", prev, ref, id)
			}
			seen[id] = ref
		}
	}
	// Stable across processes: a fixed identity has a fixed id, so a
	// client sees the same relationship id on every query.
	if got := RelationshipID(exec.EdgeRef{Src: 1, Dst: 2, EType: 3, Seq: 4}); got != int64(5693991542372653148) {
		t.Fatalf("RelationshipID changed: %d, want %d", got, int64(5693991542372653148))
	}
}

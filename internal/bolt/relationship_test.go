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
	v := ValueOf(exec.Edge(exec.EdgeRef{Src: 3, Dst: 4, EType: 2, Seq: 9}))
	r, ok := v.(Relationship)
	if !ok || r.ID != 9 || r.StartID != 3 || r.EndID != 4 {
		t.Fatalf("ValueOf(edge) = %#v", v)
	}
}

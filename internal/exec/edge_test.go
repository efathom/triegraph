package exec

import "testing"

func TestAnEdgeValueRoundTripsAndOrders(t *testing.T) {
	e := EdgeRef{Src: 7, Dst: 9, EType: 3, Seq: 42}
	v := Edge(e)
	if v.Kind() != KindEdge {
		t.Fatalf("kind = %v", v.Kind())
	}
	got, ok := v.AsEdge()
	if !ok || got != e {
		t.Fatalf("AsEdge = %+v %v, want %+v", got, ok, e)
	}
	if _, ok := VID(7).AsEdge(); ok {
		t.Fatal("a vertex read back as an edge")
	}
	other := Edge(EdgeRef{Src: 7, Dst: 9, EType: 3, Seq: 43})
	if Compare(v, v) != 0 || Compare(v, other) == 0 {
		t.Fatal("edges do not compare by identity")
	}
	if v.GroupKey() == other.GroupKey() || v.GroupKey() != Edge(e).GroupKey() {
		t.Fatal("GroupKey disagrees with Compare")
	}
	if Compare(v, Null()) >= 0 {
		t.Fatal("null must sort after an edge")
	}
}

func TestAPropertyMapRoundTrips(t *testing.T) {
	in := map[uint16]Value{1: Int(1), 2: Str("x"), 9: Float(2.5), 4: Bool(true)}
	out, err := DecodePropMap(EncodePropMap(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(in) {
		t.Fatalf("out = %v, want %v", out, in)
	}
	for k, v := range in {
		if Compare(out[k], v) != 0 {
			t.Fatalf("prop %d = %v, want %v", k, out[k], v)
		}
	}
	// Null values are not stored: a property set to null is absent.
	if b := EncodePropMap(map[uint16]Value{1: Null()}); len(b) != 0 {
		t.Fatalf("a null-only map encodes to %d bytes, want 0", len(b))
	}
}

// Every edge row written before edge properties existed carries no bytes;
// it must decode as an edge with no properties, not fail.
func TestAnEmptyEdgeRowDecodesAsNoProperties(t *testing.T) {
	for _, b := range [][]byte{nil, {}} {
		m, err := DecodePropMap(b)
		if err != nil || len(m) != 0 {
			t.Fatalf("DecodePropMap(%v) = %v, %v", b, m, err)
		}
	}
	if _, err := DecodePropMap([]byte{0xFF, 1}); err == nil {
		t.Fatal("a corrupt map decoded")
	}
}

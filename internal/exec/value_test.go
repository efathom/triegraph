package exec

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestValueRoundTrip(t *testing.T) {
	if v, ok := VID(42).AsVID(); !ok || v != 42 {
		t.Fatalf("AsVID = %d, %v", v, ok)
	}
	if _, ok := Str("x").AsVID(); ok {
		t.Error("a string reported itself as a vertex id")
	}
	if !Null().IsNull() {
		t.Error("Null() is not null")
	}
	if Int(7).IsNull() {
		t.Error("Int(7) reported null")
	}
}

// The zero Value must be null. Rows are maps, so every unbound variable in
// the engine reads back as this value; if it were a vertex id, an absent
// binding would silently look like vid:0.
func TestZeroValueIsNull(t *testing.T) {
	var v Value
	if !v.IsNull() {
		t.Fatalf("zero Value is %v, want null", v)
	}
	if got := (Row{})["absent"]; !got.IsNull() {
		t.Errorf("Row lookup of an absent key = %v, want null", got)
	}
}

// Cypher orders NULL last ascending; within a type, natural order.
func TestValueCompareOrdersByTypeThenValue(t *testing.T) {
	cases := []struct {
		a, b Value
		want int
	}{
		{Int(1), Int(2), -1},
		{Int(2), Int(2), 0},
		{Str("a"), Str("b"), -1},
		{Float(1.5), Float(1.25), 1},
		{Bool(false), Bool(true), -1},
		{VID(1), VID(2), -1},
		{Int(1), Null(), -1}, // non-null sorts before null
		{Null(), Int(1), 1},
		{Null(), Null(), 0},
	}
	for _, c := range cases {
		if got := Compare(c.a, c.b); got != c.want {
			t.Errorf("Compare(%v, %v) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

// Numbers compare numerically across Int and Float. Sorting by kind first
// would put every Int before every Float, so `ORDER BY n` over a mixed
// column would not be ordered at all.
func TestValueCompareIsNumericAcrossIntAndFloat(t *testing.T) {
	cases := []struct {
		a, b Value
		want int
	}{
		{Int(1), Float(1), 0},
		{Int(1), Float(1.5), -1},
		{Float(1.5), Int(2), -1},
		{Int(3), Float(1.5), 1},
		{Float(math.Copysign(0, -1)), Int(0), 0},
	}
	for _, c := range cases {
		if got := Compare(c.a, c.b); got != c.want {
			t.Errorf("Compare(%v, %v) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

// NaN must not break the sort's total order, and must group with itself.
func TestValueNaNIsTotallyOrdered(t *testing.T) {
	nan := Float(math.NaN())
	if got := Compare(nan, nan); got != 0 {
		t.Errorf("Compare(NaN, NaN) = %d, want 0", got)
	}
	if got := Compare(nan, Int(1)); got != 1 {
		t.Errorf("Compare(NaN, 1) = %d, want 1 (NaN sorts after real numbers)", got)
	}
	if nan.GroupKey() != Float(math.NaN()).GroupKey() {
		t.Error("two NaNs produced different group keys")
	}
}

// Values are map keys for grouping and hash joins, so different values must
// not collide.
func TestValueGroupKeyDistinguishes(t *testing.T) {
	seen := map[string]Value{}
	for _, v := range []Value{
		VID(1), Int(1), Str("1"), Bool(true), Null(), Str(""), Float(1.5),
	} {
		k := v.GroupKey()
		if prev, dup := seen[k]; dup {
			t.Errorf("group key collision: %v and %v", prev, v)
		}
		seen[k] = v
	}
	a, b := VID(5), VID(5)
	if a.GroupKey() != b.GroupKey() {
		t.Error("equal values produced different group keys")
	}
}

// GroupKey backs Aggregate and HashJoin, so it must agree with Compare:
// two values that `=` considers equal have to land in the same group, or a
// join across an Int column and a Float column silently drops every row.
func TestValueGroupKeyAgreesWithCompare(t *testing.T) {
	pairs := [][2]Value{
		{Int(1), Float(1)},
		{Float(math.Copysign(0, -1)), Float(0)},
		{Int(-7), Float(-7)},
	}
	for _, p := range pairs {
		if Compare(p[0], p[1]) != 0 {
			t.Fatalf("test premise: Compare(%v, %v) != 0", p[0], p[1])
		}
		if p[0].GroupKey() != p[1].GroupKey() {
			t.Errorf("%v and %v compare equal but group apart", p[0], p[1])
		}
	}
}

func TestVectorValueRoundTrip(t *testing.T) {
	v := Vector32([]float32{1, 0.5, -2})
	if v.Kind() != KindVector {
		t.Fatalf("kind = %v", v.Kind())
	}
	b := EncodeValue(v)
	back, err := DecodeValue(b)
	if err != nil {
		t.Fatal(err)
	}
	dt, dims, data, ok := back.AsVector()
	if !ok || dt != VecFP32 || dims != 3 || len(data) != 12 {
		t.Fatalf("AsVector = %v %d %d %v", dt, dims, len(data), ok)
	}
	if f := math.Float32frombits(binary.LittleEndian.Uint32(data[4:8])); f != 0.5 {
		t.Errorf("element 1 = %v, want 0.5", f)
	}
	if Compare(v, Vector32([]float32{1})) == 0 {
		t.Error("different vectors compared equal")
	}
	if Compare(v, Vector32([]float32{1, 0.5, -2})) != 0 || Compare(v, Vector32([]float32{1, 0.5, 2})) == 0 {
		t.Error("vector equality is not bytewise")
	}
	if Compare(v, Null()) >= 0 || Compare(v, Bool(true)) <= 0 {
		t.Error("vectors should sort after every scalar kind and before null")
	}
	if v.GroupKey() != Vector32([]float32{1, 0.5, -2}).GroupKey() {
		t.Error("equal vectors group apart")
	}
	if _, ok := v.AsString(); ok {
		t.Error("a vector reported itself as a string")
	}
	if v.String() != "vector<fp32>[3]" {
		t.Errorf("String() = %q", v.String())
	}
	// A malformed payload is refused rather than decoded to garbage.
	if _, err := DecodeValue([]byte{6, 0, 3, 0, 1, 2}); err == nil {
		t.Error("a vector whose data is shorter than dims×width decoded")
	}
	h := Vector16([]uint16{0x3c00, 0xc000}) // 1.0, -2.0
	dt, dims, data, _ = h.AsVector()
	if dt != VecFP16 || dims != 2 || len(data) != 4 {
		t.Errorf("fp16 vector = %v %d %d", dt, dims, len(data))
	}
	if Float16ToFloat32(0x3c00) != 1 || Float16ToFloat32(0xc000) != -2 || Float16ToFloat32(0x3555) < 0.333 ||
		Float16ToFloat32(0x0001) != 5.960464477539063e-08 {
		t.Error("half-float widening is wrong")
	}
	raw := VectorRaw(VecFP32, 1, []byte{0, 0, 0x80, 0x3f})
	if Compare(raw, Vector32([]float32{1})) != 0 {
		t.Error("VectorRaw differs from Vector32 for the same row")
	}
}

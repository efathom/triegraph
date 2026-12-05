package exec

import (
	"encoding/binary"
	"math"
	"strconv"
)

// Kind discriminates a Value.
//
// KindNull is deliberately the ZERO kind. Rows are maps, and a missing key
// yields the zero Value; if that zero were a vertex id, every unbound
// variable would silently read back as vid:0 — an absent OPTIONAL binding,
// an unprojected column, an aggregate over a group where the variable was
// never bound. Making null the zero value turns that whole class of bug
// into the correct answer.
//
// Kind order is NOT the sort order: Compare handles nulls and numeric
// promotion explicitly, and the persisted encoding uses its own stable tags
// (see EncodeValue), so this enum may be reordered without a data format
// change.
type Kind uint8

const (
	KindNull Kind = iota
	KindVID
	KindInt
	KindFloat
	KindString
	KindBool
	// KindVector is a fixed-width float array: a feature row (design
	// 2026-09-12, §5). Stored with the vertex, replicated and moved with it;
	// served to trainers from arenas built out of it. It has no natural
	// order; Compare orders it bytewise so a sort stays total.
	KindVector
	// KindEdge is one relationship: its full identity (EdgeRef), carried
	// in the value so a later clause can read its properties or delete it.
	KindEdge
)

// Value is one result cell. It is a fixed-size struct with no pointers
// other than the string header, so rows stay cheap to copy and do not
// give the GC a graph to scan (spec §5, plan rule 1).
type Value struct {
	kind Kind
	num  uint64 // VID, int64 bits, float64 bits, or bool
	str  string
}

func VID(v uint64) Value { return Value{kind: KindVID, num: v} }
func Int(v int64) Value  { return Value{kind: KindInt, num: uint64(v)} }
func Str(v string) Value { return Value{kind: KindString, str: v} }
func Null() Value        { return Value{} }

// Float normalizes negative zero to positive zero so that Compare and
// GroupKey agree: -0.0 == 0.0 numerically, and two values that compare
// equal must group equal.
func Float(v float64) Value {
	if v == 0 {
		v = 0
	}
	return Value{kind: KindFloat, num: math.Float64bits(v)}
}

func Bool(v bool) Value {
	var n uint64
	if v {
		n = 1
	}
	return Value{kind: KindBool, num: n}
}

func (v Value) Kind() Kind   { return v.kind }
func (v Value) IsNull() bool { return v.kind == KindNull }

// AsVID reports the bound vertex id, or false if this is not a vertex.
func (v Value) AsVID() (uint64, bool) { return v.num, v.kind == KindVID }

func (v Value) AsInt() (int64, bool)     { return int64(v.num), v.kind == KindInt }
func (v Value) AsFloat() (float64, bool) { return math.Float64frombits(v.num), v.kind == KindFloat }
func (v Value) AsString() (string, bool) { return v.str, v.kind == KindString }
func (v Value) AsBool() (bool, bool)     { return v.num != 0, v.kind == KindBool }

// VecDType is a vector's element type. The values are the wire DType of
// the sampling IDL (FP32 = 0, FP16 = 1) so a feature block carries it
// through unchanged.
type VecDType uint8

const (
	VecFP32 VecDType = 0
	VecFP16 VecDType = 1
)

// Width is the element size in bytes.
func (d VecDType) Width() int {
	if d == VecFP16 {
		return 2
	}
	return 4
}

// MaxVectorDims bounds a vector's dimension: it travels in a uint16.
const MaxVectorDims = 65535

// A vector's payload rides in Value.str, so no field is added to every
// cell for the sake of one kind: [dtype u8][dims u16 LE][data LE].
const vecHeaderLen = 3

// Vector32 makes an fp32 vector value. More than MaxVectorDims elements
// are truncated to it; the loader checks dims before it gets here.
func Vector32(vals []float32) Value {
	if len(vals) > MaxVectorDims {
		vals = vals[:MaxVectorDims]
	}
	b := make([]byte, vecHeaderLen+4*len(vals))
	b[0] = byte(VecFP32)
	binary.LittleEndian.PutUint16(b[1:3], uint16(len(vals)))
	for i, f := range vals {
		binary.LittleEndian.PutUint32(b[vecHeaderLen+4*i:], math.Float32bits(f))
	}
	return Value{kind: KindVector, str: string(b)}
}

// Vector16 makes an fp16 vector from raw half-float bits.
func Vector16(raw []uint16) Value {
	if len(raw) > MaxVectorDims {
		raw = raw[:MaxVectorDims]
	}
	b := make([]byte, vecHeaderLen+2*len(raw))
	b[0] = byte(VecFP16)
	binary.LittleEndian.PutUint16(b[1:3], uint16(len(raw)))
	for i, h := range raw {
		binary.LittleEndian.PutUint16(b[vecHeaderLen+2*i:], h)
	}
	return Value{kind: KindVector, str: string(b)}
}

// VectorRaw makes a vector from already little-endian row bytes of the
// given type and dimension, which is what a .npy body holds.
func VectorRaw(dt VecDType, dims int, data []byte) Value {
	b := make([]byte, vecHeaderLen+len(data))
	b[0] = byte(dt)
	binary.LittleEndian.PutUint16(b[1:3], uint16(dims))
	copy(b[vecHeaderLen:], data)
	return Value{kind: KindVector, str: string(b)}
}

// AsVector returns the element type, dimension and little-endian data.
func (v Value) AsVector() (VecDType, int, []byte, bool) {
	if v.kind != KindVector || len(v.str) < vecHeaderLen {
		return 0, 0, nil, false
	}
	dt := VecDType(v.str[0])
	dims := int(binary.LittleEndian.Uint16([]byte(v.str[1:3])))
	return dt, dims, []byte(v.str[vecHeaderLen:]), true
}

// IsNumber reports whether v participates in numeric comparison and
// arithmetic (Int or Float).
func (v Value) IsNumber() bool { return v.kind == KindInt || v.kind == KindFloat }

// Number coerces an Int or Float to float64.
func (v Value) Number() (float64, bool) {
	switch v.kind {
	case KindInt:
		return float64(int64(v.num)), true
	case KindFloat:
		return math.Float64frombits(v.num), true
	}
	return 0, false
}

// sortRank orders the type groups for ORDER BY. Numbers share one rank so
// Int and Float interleave; NULL takes the highest rank so ascending order
// puts it last, matching Cypher.
func sortRank(k Kind) int {
	switch k {
	case KindNull:
		return 6
	case KindEdge:
		return 5
	case KindVID:
		return 0
	case KindInt, KindFloat:
		return 1
	case KindString:
		return 2
	case KindVector:
		return 4
	default: // KindBool
		return 3
	}
}

// Compare orders two values: NULL last, numbers compared numerically across
// Int and Float, and otherwise by kind group then natural order.
//
// NaN is ordered after every other number and equal to itself, so a sort is
// a total order and GroupKey (which canonicalises NaN) agrees with it.
func Compare(a, b Value) int {
	ra, rb := sortRank(a.kind), sortRank(b.kind)
	if ra != rb {
		return cmpInt(ra, rb)
	}
	switch {
	case a.kind == KindNull:
		return 0
	case ra == 1: // both numeric
		return cmpNum(a, b)
	case a.kind == KindString, a.kind == KindVector, a.kind == KindEdge:
		// Edges compare by their fixed-width big-endian identity, so the
		// order is (src, dst, type, seq).
		// Vectors bytewise: not a meaningful order, but a total one, so a
		// sort over a column that happens to hold them terminates
		// consistently and equal vectors compare equal.
		switch {
		case a.str < b.str:
			return -1
		case a.str > b.str:
			return 1
		}
		return 0
	default: // KindVID, KindBool
		return cmpU64(a.num, b.num)
	}
}

// cmpNum compares two numeric values. Two Ints compare as int64 so large
// magnitudes do not lose precision through float64.
func cmpNum(a, b Value) int {
	if ai, ok := a.AsInt(); ok {
		if bi, ok := b.AsInt(); ok {
			return cmpI64(ai, bi)
		}
	}
	af, _ := a.Number()
	bf, _ := b.Number()
	an, bn := math.IsNaN(af), math.IsNaN(bf)
	switch {
	case an && bn:
		return 0
	case an:
		return 1 // NaN sorts after every real number
	case bn:
		return -1
	case af < bf:
		return -1
	case af > bf:
		return 1
	}
	return 0
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpU64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpI64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// canonNaN is the single NaN bit pattern GroupKey uses, so every NaN
// groups together even though NaN bit patterns differ.
var canonNaN = math.Float64bits(math.NaN())

// GroupKey returns a byte string that is equal exactly when two values
// compare equal. Aggregate and HashJoin key on it, so it must agree with
// Compare — a float holding an integral value therefore encodes as its Int
// form, so a hash join across an Int column and a Float column matches the
// rows `=` would match. The kind byte is what stops Int(1) colliding with
// Str("1").
func (v Value) GroupKey() string {
	k, n := v.kind, v.num
	if k == KindFloat {
		f := math.Float64frombits(n)
		switch {
		case math.IsNaN(f):
			n = canonNaN
		case f == math.Trunc(f) && f >= -(1<<62) && f <= 1<<62:
			k, n = KindInt, uint64(int64(f))
		}
	}
	b := make([]byte, 0, 9+len(v.str))
	b = append(b, byte(k))
	b = binary.BigEndian.AppendUint64(b, n)
	b = append(b, v.str...)
	return string(b)
}

// String renders a value for EXPLAIN output and error messages.
func (v Value) String() string {
	switch v.kind {
	case KindNull:
		return "null"
	case KindString:
		return strconv.Quote(v.str)
	case KindInt:
		return strconv.FormatInt(int64(v.num), 10)
	case KindFloat:
		return strconv.FormatFloat(math.Float64frombits(v.num), 'g', -1, 64)
	case KindBool:
		return strconv.FormatBool(v.num != 0)
	case KindEdge:
		e, _ := v.AsEdge()
		return "edge:" + strconv.FormatUint(e.Src, 10) + "-[" + strconv.FormatUint(uint64(e.EType), 10) +
			"]->" + strconv.FormatUint(e.Dst, 10) + "#" + strconv.FormatUint(e.Seq, 10)
	case KindVector:
		dt, dims, _, _ := v.AsVector()
		if dt == VecFP16 {
			return "vector<fp16>[" + strconv.Itoa(dims) + "]"
		}
		return "vector<fp32>[" + strconv.Itoa(dims) + "]"
	default:
		return "vid:" + strconv.FormatUint(v.num, 10)
	}
}

// Temporal layouts. M1 has no temporal Value kind, so dates travel as
// strings — which is workable precisely because these layouts are
// fixed-width and lexicographically ordered, so `<` on the string is `<` on
// the instant. Both the Bolt decoder (for temporal parameters a driver
// sends) and the LDBC loader (for temporal columns it reads) normalize to
// them, so a query can compare a loaded property against a driver-supplied
// date and get the right answer.
const (
	DateLayout      = "2006-01-02"
	DateTimeLayout  = "2006-01-02T15:04:05.000-0700"
	LocalTimeLayout = "15:04:05.000"
)

// Float16ToFloat32 widens an IEEE 754 half-precision bit pattern. Feature
// rows are served to trainers as the raw halves; this exists for the few
// places (Bolt, EXPLAIN) that render one as a number.
func Float16ToFloat32(h uint16) float32 {
	sign := uint32(h>>15) << 31
	exp := uint32(h>>10) & 0x1f
	mant := uint32(h & 0x3ff)
	switch exp {
	case 0:
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		// Subnormal: normalise.
		e := uint32(127 - 15 + 1)
		for mant&0x400 == 0 {
			mant <<= 1
			e--
		}
		mant &= 0x3ff
		return math.Float32frombits(sign | e<<23 | mant<<13)
	case 0x1f:
		return math.Float32frombits(sign | 0xff<<23 | mant<<13)
	}
	return math.Float32frombits(sign | (exp+127-15)<<23 | mant<<13)
}

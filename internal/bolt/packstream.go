package bolt

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"sort"
	"time"

	"triegraph/internal/exec"
)

// PackStream v2 markers (Bolt 4.4/5.x).
const (
	mNull    = 0xC0
	mFalse   = 0xC2
	mTrue    = 0xC3
	mFloat64 = 0xC1
	mInt8    = 0xC8
	mInt16   = 0xC9
	mInt32   = 0xCA
	mInt64   = 0xCB
	mString8 = 0xD0
	mList8   = 0xD4
	mMap8    = 0xD8
)

// PackStream v2 structure tags for the temporal types every Neo4j driver
// sends. A driver encodes a date parameter as a tagged structure, not as a
// scalar, so rejecting structures in value position makes any query with a
// date parameter — which is most of LDBC SNB Interactive — impossible to
// run.
const (
	tagDate          = 0x44 // 'D' days since epoch
	tagTime          = 0x54 // 'T' nanos since midnight, tz offset seconds
	tagLocalTime     = 0x74 // 't' nanos since midnight
	tagDateTime      = 0x46 // 'F' local seconds, nanos, tz offset seconds
	tagDateTimeZone  = 0x66 // 'f' local seconds, nanos, tz id
	tagLocalDateTime = 0x64 // 'd' seconds since epoch, nanos
	tagDuration      = 0x45 // 'E' months, days, seconds, nanos
	tagPoint2D       = 0x58 // 'X'
	tagPoint3D       = 0x59 // 'Y'
)

// Packer builds a PackStream payload.
type Packer struct{ buf []byte }

func (p *Packer) Bytes() []byte { return p.buf }
func (p *Packer) Reset()        { p.buf = p.buf[:0] }

// WriteStruct writes a tagged structure — every Bolt message is one.
func (p *Packer) WriteStruct(sig byte, fields ...any) error {
	if len(fields) > 15 {
		return fmt.Errorf("bolt: struct has %d fields, max 15", len(fields))
	}
	p.buf = append(p.buf, 0xB0|byte(len(fields)), sig)
	for _, f := range fields {
		if err := p.WriteValue(f); err != nil {
			return err
		}
	}
	return nil
}

func (p *Packer) WriteValue(v any) error {
	switch t := v.(type) {
	case nil:
		p.buf = append(p.buf, mNull)
	case bool:
		if t {
			p.buf = append(p.buf, mTrue)
		} else {
			p.buf = append(p.buf, mFalse)
		}
	case int64:
		p.writeInt(t)
	case int:
		p.writeInt(int64(t))
	case float64:
		p.buf = append(p.buf, mFloat64)
		p.buf = binary.BigEndian.AppendUint64(p.buf, math.Float64bits(t))
	case string:
		p.writeStr(t)
	case []any:
		p.writeSize(0x90, mList8, len(t))
		for _, e := range t {
			if err := p.WriteValue(e); err != nil {
				return err
			}
		}
	case map[string]any:
		p.writeSize(0xA0, mMap8, len(t))
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys) // deterministic output makes wire tests possible
		for _, k := range keys {
			p.writeStr(k)
			if err := p.WriteValue(t[k]); err != nil {
				return err
			}
		}
	case Relationship:
		return p.WriteStruct(tagRelationship, t.ID, t.StartID, t.EndID, t.Type, nonNilProps(t.Props))
	default:
		return fmt.Errorf("bolt: cannot pack %T", v)
	}
	return nil
}

// tagRelationship is the PackStream structure of a relationship
// (Bolt 4: id, start node id, end node id, type, properties).
const tagRelationship = 0x52 // 'R'

// Relationship is a relationship value as Bolt sends it. The endpoint ids
// are vertex ids; the relationship's own id is RelationshipID.
type Relationship struct {
	ID, StartID, EndID int64
	Type               string
	Props              map[string]any
}

func nonNilProps(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

func (p *Packer) writeInt(n int64) {
	switch {
	case n >= -16 && n < 128: // TINY_INT: one byte, including negatives
		p.buf = append(p.buf, byte(n))
	case n >= math.MinInt8 && n <= math.MaxInt8:
		p.buf = append(p.buf, mInt8, byte(n))
	case n >= math.MinInt16 && n <= math.MaxInt16:
		p.buf = append(p.buf, mInt16)
		p.buf = binary.BigEndian.AppendUint16(p.buf, uint16(n))
	case n >= math.MinInt32 && n <= math.MaxInt32:
		p.buf = append(p.buf, mInt32)
		p.buf = binary.BigEndian.AppendUint32(p.buf, uint32(n))
	default:
		p.buf = append(p.buf, mInt64)
		p.buf = binary.BigEndian.AppendUint64(p.buf, uint64(n))
	}
}

func (p *Packer) writeStr(s string) {
	p.writeSize(0x80, mString8, len(s))
	p.buf = append(p.buf, s...)
}

// writeSize emits a tiny marker when n < 16, else the 8/16/32-bit form.
func (p *Packer) writeSize(tiny, base byte, n int) {
	switch {
	case n < 16:
		p.buf = append(p.buf, tiny|byte(n))
	case n <= math.MaxUint8:
		p.buf = append(p.buf, base, byte(n))
	case n <= math.MaxUint16:
		p.buf = append(p.buf, base+1)
		p.buf = binary.BigEndian.AppendUint16(p.buf, uint16(n))
	default:
		p.buf = append(p.buf, base+2)
		p.buf = binary.BigEndian.AppendUint32(p.buf, uint32(n))
	}
}

// Unpacker decodes a PackStream payload.
type Unpacker struct{ r io.Reader }

func NewUnpacker(r io.Reader) *Unpacker { return &Unpacker{r: r} }

var errTruncated = errors.New("bolt: truncated packstream value")

// maxSize bounds a single string/list/map allocation. Without it a peer can
// send a 32-bit size marker claiming billions of elements and make the
// decoder allocate without bound (OOM) before it ever reads the payload.
const maxSize = 1 << 20

func (u *Unpacker) byteAt() (byte, error) {
	var b [1]byte
	if _, err := io.ReadFull(u.r, b[:]); err != nil {
		return 0, errTruncated
	}
	return b[0], nil
}

func (u *Unpacker) bytes(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(u.r, b); err != nil {
		return nil, errTruncated
	}
	return b, nil
}

// ReadStruct decodes one tagged structure.
func (u *Unpacker) ReadStruct() (byte, []any, error) {
	m, err := u.byteAt()
	if err != nil {
		return 0, nil, err
	}
	if m&0xF0 != 0xB0 {
		return 0, nil, fmt.Errorf("bolt: marker %#x is not a struct", m)
	}
	sig, err := u.byteAt()
	if err != nil {
		return 0, nil, err
	}
	fields := make([]any, 0, m&0x0F)
	for i := byte(0); i < m&0x0F; i++ {
		v, err := u.ReadValue()
		if err != nil {
			return 0, nil, err
		}
		fields = append(fields, v)
	}
	return sig, fields, nil
}

func (u *Unpacker) ReadValue() (any, error) {
	m, err := u.byteAt()
	if err != nil {
		return nil, err
	}
	switch {
	case m == mNull:
		return nil, nil
	case m == mTrue:
		return true, nil
	case m == mFalse:
		return false, nil
	case m < 0x80 || m >= 0xF0: // TINY_INT, positive or negative
		return int64(int8(m)), nil
	case m&0xF0 == 0x80:
		return u.str(int(m & 0x0F))
	case m&0xF0 == 0x90:
		return u.list(int(m & 0x0F))
	case m&0xF0 == 0xA0:
		return u.dict(int(m & 0x0F))
	case m&0xF0 == 0xB0:
		return u.structValue(int(m & 0x0F))
	}
	switch m {
	case mFloat64:
		b, err := u.bytes(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
	case mInt8:
		b, err := u.bytes(1)
		if err != nil {
			return nil, err
		}
		return int64(int8(b[0])), nil
	case mInt16:
		b, err := u.bytes(2)
		if err != nil {
			return nil, err
		}
		return int64(int16(binary.BigEndian.Uint16(b))), nil
	case mInt32:
		b, err := u.bytes(4)
		if err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(b))), nil
	case mInt64:
		b, err := u.bytes(8)
		if err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint64(b)), nil
	}
	n, err := u.size(m)
	if err != nil {
		return nil, err
	}
	switch {
	case m >= mString8 && m <= mString8+2:
		return u.str(n)
	case m >= mList8 && m <= mList8+2:
		return u.list(n)
	case m >= mMap8 && m <= mMap8+2:
		return u.dict(n)
	}
	return nil, fmt.Errorf("bolt: unknown marker %#x", m)
}

// size reads the length that follows an 8/16/32-bit sized marker. The
// modulo assumes mString8, mList8 and mMap8 are 4 apart (0xD0, 0xD4, 0xD8);
// a future marker change breaks it silently otherwise.
//
// Markers below mString8 are rejected here rather than falling through:
// the subtraction is byte arithmetic, so a smaller marker wraps and reads a
// stray length byte before the caller ever reports "unknown marker".
func (u *Unpacker) size(m byte) (int, error) {
	if m < mString8 || m > mMap8+2 {
		return 0, fmt.Errorf("bolt: unknown marker %#x", m)
	}
	var n int
	switch (m - mString8) % 4 {
	case 0:
		b, err := u.bytes(1)
		if err != nil {
			return 0, err
		}
		n = int(b[0])
	case 1:
		b, err := u.bytes(2)
		if err != nil {
			return 0, err
		}
		n = int(binary.BigEndian.Uint16(b))
	default:
		b, err := u.bytes(4)
		if err != nil {
			return 0, err
		}
		n = int(binary.BigEndian.Uint32(b))
	}
	if n > maxSize {
		return 0, fmt.Errorf("bolt: size %d exceeds limit %d", n, maxSize)
	}
	return n, nil
}

// structValue decodes a tagged structure appearing as a value — in
// practice one of the temporal types. Unsupported shapes are named in the
// error rather than silently becoming null, so a driver sending a Point
// gets told why its query failed.
func (u *Unpacker) structValue(n int) (any, error) {
	tag, err := u.byteAt()
	if err != nil {
		return nil, err
	}
	fields := make([]any, 0, n)
	for i := 0; i < n; i++ {
		v, err := u.ReadValue()
		if err != nil {
			return nil, err
		}
		fields = append(fields, v)
	}
	ints := func(want int) ([]int64, error) {
		if len(fields) < want {
			return nil, fmt.Errorf("bolt: struct %#x has %d fields, want %d", tag, len(fields), want)
		}
		out := make([]int64, want)
		for i := 0; i < want; i++ {
			v, ok := fields[i].(int64)
			if !ok {
				return nil, fmt.Errorf("bolt: struct %#x field %d is %T, want an integer", tag, i, fields[i])
			}
			out[i] = v
		}
		return out, nil
	}
	switch tag {
	case tagDate:
		f, err := ints(1)
		if err != nil {
			return nil, err
		}
		return time.Unix(f[0]*86400, 0).UTC().Format(exec.DateLayout), nil
	case tagLocalDateTime:
		f, err := ints(2)
		if err != nil {
			return nil, err
		}
		return time.Unix(f[0], f[1]).UTC().Format(exec.DateTimeLayout), nil
	case tagDateTime:
		// Bolt 4.x carries LOCAL seconds plus the offset, so the instant is
		// seconds-offset. (Bolt 5.0 switched to UTC seconds; this server
		// negotiates 4.x only.)
		f, err := ints(3)
		if err != nil {
			return nil, err
		}
		zone := time.FixedZone("", int(f[2]))
		return time.Unix(f[0]-f[2], f[1]).In(zone).Format(exec.DateTimeLayout), nil
	case tagDateTimeZone:
		f, err := ints(2)
		if err != nil {
			return nil, err
		}
		return time.Unix(f[0], f[1]).UTC().Format(exec.DateTimeLayout), nil
	case tagLocalTime:
		f, err := ints(1)
		if err != nil {
			return nil, err
		}
		return time.Unix(0, f[0]).UTC().Format(exec.LocalTimeLayout), nil
	case tagTime:
		f, err := ints(2)
		if err != nil {
			return nil, err
		}
		return time.Unix(0, f[0]).UTC().Format(exec.LocalTimeLayout), nil
	case tagDuration:
		return nil, fmt.Errorf("bolt: duration parameters are not supported yet")
	case tagPoint2D, tagPoint3D:
		return nil, fmt.Errorf("bolt: spatial parameters are not supported yet")
	default:
		return nil, fmt.Errorf("bolt: unsupported structure tag %#x in value position", tag)
	}
}

func (u *Unpacker) str(n int) (string, error) {
	b, err := u.bytes(n)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (u *Unpacker) list(n int) ([]any, error) {
	out := make([]any, 0, n)
	for i := 0; i < n; i++ {
		v, err := u.ReadValue()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func (u *Unpacker) dict(n int) (map[string]any, error) {
	out := make(map[string]any, n)
	for i := 0; i < n; i++ {
		k, err := u.ReadValue()
		if err != nil {
			return nil, err
		}
		ks, ok := k.(string)
		if !ok {
			return nil, fmt.Errorf("bolt: map key is %T, want string", k)
		}
		v, err := u.ReadValue()
		if err != nil {
			return nil, err
		}
		out[ks] = v
	}
	return out, nil
}

// ValueOf converts an exec.Value into the any-shape the packer writes.
func ValueOf(v exec.Value) any {
	switch v.Kind() {
	case exec.KindNull:
		return nil
	case exec.KindString:
		s, _ := v.AsString()
		return s
	case exec.KindInt:
		i, _ := v.AsInt()
		return i
	case exec.KindFloat:
		f, _ := v.AsFloat()
		return f
	case exec.KindBool:
		b, _ := v.AsBool()
		return b
	case exec.KindVector:
		return vectorOf(v)
	case exec.KindEdge:
		// Identity only: the type name and properties need the catalog and
		// the store, which the executor fills in when it has them.
		e, _ := v.AsEdge()
		return Relationship{ID: RelationshipID(e), StartID: int64(e.Src), EndID: int64(e.Dst)}
	default: // KindVID — drivers see the raw id until node objects land
		id, _ := v.AsVID()
		return int64(id)
	}
}

// vectorOf renders a feature vector as a list of floats: the only shape a
// driver has for it. fp16 is widened element by element; fp32 exactly.
func vectorOf(v exec.Value) any {
	dt, dims, data, _ := v.AsVector()
	out := make([]any, dims)
	for i := range out {
		if dt == exec.VecFP16 {
			out[i] = float64(exec.Float16ToFloat32(binary.LittleEndian.Uint16(data[2*i:])))
		} else {
			out[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(data[4*i:])))
		}
	}
	return out
}

// RelationshipID is a relationship's Bolt id: a stable hash of its whole
// identity, kept non-negative. Not the sequence number alone -- every edge
// written before edges had one carries seq 0, and drivers key
// relationships by id when they assemble a graph, so those edges would
// collapse into one.
func RelationshipID(e exec.EdgeRef) int64 {
	b := make([]byte, 0, 26)
	b = binary.BigEndian.AppendUint64(b, e.Src)
	b = binary.BigEndian.AppendUint64(b, e.Dst)
	b = binary.BigEndian.AppendUint16(b, e.EType)
	b = binary.BigEndian.AppendUint64(b, e.Seq)
	h := fnv.New64a()
	_, _ = h.Write(b)
	return int64(h.Sum64() >> 1)
}

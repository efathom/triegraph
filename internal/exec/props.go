package exec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"triegraph/internal/kv"
)

// PropertySource reads vertex properties for projection and filtering.
type PropertySource interface {
	// Prop returns the value of prop on vid, or Null if unset.
	Prop(vid uint64, prop uint16) (Value, error)
}

// KVPropertySource reads tag 0x03 rows inside an open read transaction.
type KVPropertySource struct {
	txn *kv.Txn
	pid uint32
}

func NewKVPropertySource(x *kv.Txn, pid uint32) *KVPropertySource {
	return &KVPropertySource{txn: x, pid: pid}
}

func (p *KVPropertySource) Prop(vid uint64, prop uint16) (Value, error) {
	b, err := p.txn.Get(kv.VertexPropKey(p.pid, vid, prop))
	if errors.Is(err, kv.ErrNotFound) {
		return Null(), nil
	}
	if err != nil {
		return Null(), err
	}
	return DecodeValue(b)
}

// Persisted value tags. These are a STABLE on-disk contract and are
// deliberately not Kind values: reordering the Kind enum (as making null the
// zero kind required) must never reinterpret rows already written to Badger.
type propTag byte

const (
	tagNull   propTag = 0
	tagVID    propTag = 1
	tagInt    propTag = 2
	tagFloat  propTag = 3
	tagString propTag = 4
	tagBool   propTag = 5
	tagVector propTag = 6
)

// VectorTag is the first byte of an encoded KindVector property, exported
// so a scan can skip non-vector rows without decoding them.
const VectorTag = byte(tagVector)

// EncodeValue serialises a property value: | tag:1 | payload |. Strings
// carry their bytes; scalars carry 8 big-endian bytes.
func EncodeValue(v Value) []byte {
	var t propTag
	switch v.Kind() {
	case KindNull:
		return []byte{byte(tagNull)}
	case KindString:
		s, _ := v.AsString()
		return append([]byte{byte(tagString)}, s...)
	case KindVector:
		// The vector's own header and data, as held in str.
		return append([]byte{byte(tagVector)}, v.str...)
	case KindVID:
		t = tagVID
	case KindInt:
		t = tagInt
	case KindFloat:
		t = tagFloat
	default:
		t = tagBool
	}
	b := make([]byte, 1, 9)
	b[0] = byte(t)
	return binary.BigEndian.AppendUint64(b, v.num)
}

// DecodeValue is the inverse of EncodeValue.
func DecodeValue(b []byte) (Value, error) {
	if len(b) == 0 {
		return Null(), fmt.Errorf("exec: empty property value")
	}
	t := propTag(b[0])
	switch t {
	case tagNull:
		return Null(), nil
	case tagString:
		return Str(string(b[1:])), nil
	case tagVector:
		v := Value{kind: KindVector, str: string(b[1:])}
		dt, dims, data, ok := v.AsVector()
		if !ok || (dt != VecFP32 && dt != VecFP16) || len(data) != dims*dt.Width() {
			return Null(), fmt.Errorf("exec: malformed vector property (%d bytes)", len(b))
		}
		return v, nil
	case tagVID, tagInt, tagFloat, tagBool:
		if len(b) != 9 {
			return Null(), fmt.Errorf("exec: property of tag %d is %d bytes, want 9", t, len(b))
		}
		n := binary.BigEndian.Uint64(b[1:])
		switch t {
		case tagVID:
			return VID(n), nil
		case tagInt:
			return Int(int64(n)), nil
		case tagFloat:
			return Float(math.Float64frombits(n)), nil
		default:
			return Bool(n != 0), nil
		}
	default:
		return Null(), fmt.Errorf("exec: unknown property tag %d", t)
	}
}

// LabelSource answers "does this vertex carry this label?" — the check
// behind a label constraint on a variable the plan bound by expansion
// rather than by scanning that label's index.
type LabelSource interface {
	HasLabel(vid uint64, label uint16) (bool, error)
}

// KVLabelSource reads the label index (tag 0x05) inside an open read
// transaction. The lookup is a point Get on an existing index key, not a
// scan.
type KVLabelSource struct {
	txn *kv.Txn
	pid uint32
}

func NewKVLabelSource(x *kv.Txn, pid uint32) *KVLabelSource {
	return &KVLabelSource{txn: x, pid: pid}
}

func (s *KVLabelSource) HasLabel(vid uint64, label uint16) (bool, error) {
	_, err := s.txn.Get(kv.LabelIndexKey(s.pid, label, vid))
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// VertexProps returns every property of a vertex. Null-free; empty when
// the vertex has none.
func (p *KVPropertySource) VertexProps(vid uint64) (map[uint16]Value, error) {
	out := map[uint16]Value{}
	prefix := binary.BigEndian.AppendUint64(kv.PartitionTagPrefix(p.pid, kv.TagVertexProp), vid)
	err := p.txn.ScanPrefix(prefix, func(k, v []byte) error {
		if len(k) != len(prefix)+2 {
			return fmt.Errorf("exec: malformed property key (%d bytes)", len(k))
		}
		val, err := DecodeValue(v)
		if err != nil {
			return err
		}
		if !val.IsNull() {
			out[binary.BigEndian.Uint16(k[len(prefix):])] = val
		}
		return nil
	})
	return out, err
}

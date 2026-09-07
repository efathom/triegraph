package pie

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Codec converts an algorithm's value type to and from bytes for the wire.
//
// It lives here rather than beside the gRPC exchange because it is about S,
// not about transport: internal/pie stays transport-free. Only GRPCExchange
// actually uses one — InProc has no wire — which is why a Codec is supplied
// at exchange construction rather than being a method on Algorithm. An
// algorithm that never leaves one process should not have to define an
// encoding it never uses.
type Codec[S any] interface {
	Encode(S) []byte
	// Decode must report a malformed payload as an error, never as a zero
	// value. A zero that came from a truncated message is indistinguishable
	// from a real zero, and would corrupt an aggregate with nothing to show
	// for it.
	Decode([]byte) (S, error)
}

const codecWidth = 8

// Uint64Codec encodes uint64 big-endian. This is the codec for algorithms that
// propagate vertex ids — WCC, MaxID — where exactness above 2^53 is the whole
// reason the value type is not float64.
type Uint64Codec struct{}

func (Uint64Codec) Encode(v uint64) []byte {
	b := make([]byte, codecWidth)
	binary.BigEndian.PutUint64(b, v)
	return b
}

func (Uint64Codec) Decode(b []byte) (uint64, error) {
	if len(b) != codecWidth {
		return 0, fmt.Errorf("pie: uint64 payload is %d bytes, want %d", len(b), codecWidth)
	}
	return binary.BigEndian.Uint64(b), nil
}

// Float64Codec encodes float64 through its IEEE-754 bits, big-endian, so the
// payload is fixed width and a truncation is detectable.
type Float64Codec struct{}

func (Float64Codec) Encode(v float64) []byte {
	b := make([]byte, codecWidth)
	binary.BigEndian.PutUint64(b, math.Float64bits(v))
	return b
}

func (Float64Codec) Decode(b []byte) (float64, error) {
	if len(b) != codecWidth {
		return 0, fmt.Errorf("pie: float64 payload is %d bytes, want %d", len(b), codecWidth)
	}
	return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
}

// UnitCodec encodes the empty aggregate.
//
// MaxID, WCC and BFS are all Algorithm[uint64, struct{}]: they need no global
// value, but a distributed barrier still carries an aggregate slot for them
// and something has to fill it. encoding/gob cannot: it refuses a type with
// no exported fields outright, which is what rules out a single reflective
// codec for every A and is why this exists as its own two-line type.
type UnitCodec struct{}

// Encode returns nil rather than an empty non-nil slice, so the wire carries
// nothing at all for an algorithm that has nothing to say.
func (UnitCodec) Encode(struct{}) []byte { return nil }

// Decode REFUSES a non-empty payload rather than shrugging and returning the
// only value struct{} has.
//
// Bytes arriving for an empty aggregate mean the sender and the receiver
// disagree about which algorithm is running — exactly what the run driver's
// (name, version) check exists to catch — and accepting them would hide that
// disagreement behind a success, leaving the mismatch to surface later as a
// wrong answer instead of here as an error.
func (UnitCodec) Decode(b []byte) (struct{}, error) {
	if len(b) != 0 {
		return struct{}{}, fmt.Errorf("pie: unit aggregate payload is %d bytes, want 0", len(b))
	}
	return struct{}{}, nil
}

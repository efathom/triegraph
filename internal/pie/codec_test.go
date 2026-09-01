package pie

import (
	"math"
	"testing"
)

func TestUint64CodecRoundTripsExactly(t *testing.T) {
	c := Uint64Codec{}
	// The large value is the point: vertex ids in this system routinely
	// exceed 2^53, which is why the value type is not float64.
	for _, v := range []uint64{0, 1, 1 << 53, 17437937757178560392, math.MaxUint64} {
		got, err := c.Decode(c.Encode(v))
		if err != nil {
			t.Fatalf("Decode(Encode(%d)): %v", v, err)
		}
		if got != v {
			t.Errorf("round trip of %d gave %d", v, got)
		}
	}
}

func TestFloat64CodecRoundTripsExactly(t *testing.T) {
	c := Float64Codec{}
	for _, v := range []float64{0, 1, -1, 0.1, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		got, err := c.Decode(c.Encode(v))
		if err != nil {
			t.Fatalf("Decode(Encode(%v)): %v", v, err)
		}
		if got != v {
			t.Errorf("round trip of %v gave %v", v, got)
		}
	}
}

// A truncated payload must be an error, never a zero value. A message that
// silently decoded to 0 would be indistinguishable from a real zero and would
// corrupt an aggregate with no error anywhere.
func TestCodecsRejectTruncatedPayloads(t *testing.T) {
	for _, tc := range []struct {
		name string
		dec  func([]byte) error
	}{
		{"uint64", func(b []byte) error { _, err := Uint64Codec{}.Decode(b); return err }},
		{"float64", func(b []byte) error { _, err := Float64Codec{}.Decode(b); return err }},
	} {
		for _, bad := range [][]byte{nil, {}, {1}, {1, 2, 3, 4, 5, 6, 7}, {1, 2, 3, 4, 5, 6, 7, 8, 9}} {
			if err := tc.dec(bad); err == nil {
				t.Errorf("%s codec accepted a %d-byte payload; want an error", tc.name, len(bad))
			}
		}
	}
}

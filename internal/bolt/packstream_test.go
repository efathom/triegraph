package bolt

import (
	"bytes"
	"reflect"
	"testing"
)

func roundTrip(t *testing.T, v any) any {
	t.Helper()
	var p Packer
	if err := p.WriteValue(v); err != nil {
		t.Fatalf("WriteValue(%v): %v", v, err)
	}
	got, err := NewUnpacker(bytes.NewReader(p.Bytes())).ReadValue()
	if err != nil {
		t.Fatalf("ReadValue after %v: %v", v, err)
	}
	return got
}

func TestPackStreamScalarRoundTrip(t *testing.T) {
	for _, v := range []any{
		nil, true, false,
		int64(0), int64(-1), int64(127), int64(-128), int64(32767),
		int64(-2147483648), int64(9223372036854775807),
		1.5, -0.25,
		"", "hello", "ünïcödé", string(make([]byte, 300)),
	} {
		got := roundTrip(t, v)
		if !reflect.DeepEqual(got, v) {
			t.Errorf("round trip %#v -> %#v", v, got)
		}
	}
}

// Tiny ints have a single-byte encoding; the codec must use it, because
// every RECORD field pays for it.
func TestPackStreamUsesTinyIntEncoding(t *testing.T) {
	var p Packer
	if err := p.WriteValue(int64(7)); err != nil {
		t.Fatal(err)
	}
	if got := p.Bytes(); len(got) != 1 || got[0] != 0x07 {
		t.Errorf("encoded 7 as %#v, want a single 0x07 byte", got)
	}
}

func TestPackStreamListAndMap(t *testing.T) {
	list := []any{int64(1), "two", nil}
	if got := roundTrip(t, list); !reflect.DeepEqual(got, list) {
		t.Errorf("list round trip -> %#v", got)
	}
	m := map[string]any{"a": int64(1), "b": "x"}
	if got := roundTrip(t, m); !reflect.DeepEqual(got, m) {
		t.Errorf("map round trip -> %#v", got)
	}
}

func TestPackStreamStructRoundTrip(t *testing.T) {
	var p Packer
	if err := p.WriteStruct(0x70, map[string]any{"fields": []any{"a"}}); err != nil {
		t.Fatal(err)
	}
	sig, fields, err := NewUnpacker(bytes.NewReader(p.Bytes())).ReadStruct()
	if err != nil {
		t.Fatal(err)
	}
	if sig != 0x70 {
		t.Errorf("signature = %#x, want 0x70", sig)
	}
	if len(fields) != 1 {
		t.Fatalf("fields = %d, want 1", len(fields))
	}
}

// A truncated message must error, not panic: this decodes bytes off a socket.
func TestUnpackerRejectsTruncatedInput(t *testing.T) {
	for _, b := range [][]byte{{}, {0xC1}, {0xD0}, {0xD0, 0x05, 'a'}, {0xB1}} {
		if _, err := NewUnpacker(bytes.NewReader(b)).ReadValue(); err == nil {
			t.Errorf("truncated input %#v decoded without error", b)
		}
	}
}

// Drivers send dates as tagged structures, not scalars. M1 has no temporal
// Value, so they decode to the fixed-width ISO-8601 strings the LDBC loader
// writes — which compare correctly with `<` because the layout is ordered.
func TestUnpackTemporalStructures(t *testing.T) {
	cases := []struct {
		name string
		enc  []byte
		want string
	}{
		{
			// Date(0x44) with one field: days since epoch. 1989-12-04.
			name: "date",
			enc:  append([]byte{0xB1, 0x44}, intBytes(7277)...),
			want: "1989-12-04",
		},
		{
			// LocalDateTime(0x64): seconds since epoch, nanos.
			name: "local date-time",
			enc: concat([]byte{0xB2, 0x64},
				intBytes(1268832730), intBytes(447000000)),
			want: "2010-03-17T13:32:10.447+0000",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v, err := NewUnpacker(bytes.NewReader(c.enc)).ReadValue()
			if err != nil {
				t.Fatalf("ReadValue: %v", err)
			}
			if v != c.want {
				t.Errorf("decoded %q, want %q", v, c.want)
			}
		})
	}
}

// An unsupported structure has to name itself in the error rather than
// decode to null, or a query silently compares against nothing.
func TestUnpackRejectsUnsupportedStructure(t *testing.T) {
	enc := concat([]byte{0xB4, 0x45}, intBytes(0), intBytes(0), intBytes(1), intBytes(0))
	if _, err := NewUnpacker(bytes.NewReader(enc)).ReadValue(); err == nil {
		t.Fatal("duration decoded without an error")
	}
}

func intBytes(n int64) []byte {
	var p Packer
	p.writeInt(n)
	return p.Bytes()
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

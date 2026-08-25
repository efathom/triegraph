package bolt

import (
	"bytes"
	"testing"
)

// FuzzUnpack asserts the decoder never panics on socket bytes.
func FuzzUnpack(f *testing.F) {
	f.Add([]byte{0x07})
	f.Add([]byte{0xC1, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0x92, 0x01, 0x02})
	f.Add([]byte{0xA1, 0x81, 'a', 0x01})
	f.Add([]byte{0xB1, 0x70, 0xA0})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = NewUnpacker(bytes.NewReader(b)).ReadValue()
		_, _, _ = NewUnpacker(bytes.NewReader(b)).ReadStruct()
	})
}

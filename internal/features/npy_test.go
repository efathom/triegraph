package features

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"triegraph/internal/exec"
)

func npy(t *testing.T, descr string, shape string, body []byte) []byte {
	t.Helper()
	header := fmt.Sprintf("{'descr': '%s', 'fortran_order': False, 'shape': %s, }", descr, shape)
	pad := 64 - (10+len(header)+1)%64
	header += string(bytes.Repeat([]byte{' '}, pad)) + "\n"
	var b bytes.Buffer
	b.Write([]byte("\x93NUMPY\x01\x00"))
	_ = binary.Write(&b, binary.LittleEndian, uint16(len(header)))
	b.WriteString(header)
	b.Write(body)
	return b.Bytes()
}

func TestReadNPYFloat32(t *testing.T) {
	body := make([]byte, 6*4)
	for i := 0; i < 6; i++ {
		binary.LittleEndian.PutUint32(body[4*i:], uint32(i))
	}
	dt, rows, dims, data, err := ReadNPY(bytes.NewReader(npy(t, "<f4", "(2, 3)", body)))
	if err != nil {
		t.Fatal(err)
	}
	if dt != exec.VecFP32 || rows != 2 || dims != 3 || !bytes.Equal(data, body) {
		t.Errorf("got %v %d %d %d bytes", dt, rows, dims, len(data))
	}
	dt, rows, dims, _, err = ReadNPY(bytes.NewReader(npy(t, "<f2", "(3, 2)", make([]byte, 12))))
	if err != nil || dt != exec.VecFP16 || rows != 3 || dims != 2 {
		t.Errorf("fp16: %v %d %d %v", dt, rows, dims, err)
	}
}

func TestReadNPYRejectsWhatItCannotServe(t *testing.T) {
	if _, _, _, _, err := ReadNPY(bytes.NewReader(npy(t, "<f8", "(1, 1)", make([]byte, 8)))); err == nil {
		t.Error("float64 accepted")
	}
	if _, _, _, _, err := ReadNPY(bytes.NewReader(npy(t, "<f4", "(4,)", make([]byte, 16)))); err == nil {
		t.Error("a 1-D array accepted")
	}
	if _, _, _, _, err := ReadNPY(bytes.NewReader(npy(t, "<f4", "(2, 3)", make([]byte, 8)))); err == nil {
		t.Error("a short body accepted")
	}
	if _, _, _, _, err := ReadNPY(bytes.NewReader([]byte("not numpy at all"))); err == nil {
		t.Error("garbage accepted")
	}
	f := npy(t, "<f4", "(1, 1)", make([]byte, 4))
	f = bytes.Replace(f, []byte("'fortran_order': False"), []byte("'fortran_order': True "), 1)
	if _, _, _, _, err := ReadNPY(bytes.NewReader(f)); err == nil {
		t.Error("a Fortran-ordered array accepted")
	}
}

func TestWriteNPYRoundTrips(t *testing.T) {
	body := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	var b bytes.Buffer
	if err := WriteNPY(&b, exec.VecFP32, 2, 1, body); err != nil {
		t.Fatal(err)
	}
	if b.Len()%64 != len(body)%64 {
		t.Errorf("body is not 64-byte aligned: file is %d bytes", b.Len())
	}
	dt, rows, dims, data, err := ReadNPY(&b)
	if err != nil || dt != exec.VecFP32 || rows != 2 || dims != 1 || !bytes.Equal(data, body) {
		t.Errorf("round trip: %v %d %d %v %v", dt, rows, dims, data, err)
	}
	if err := WriteNPY(&b, exec.VecFP32, 2, 1, body[:4]); err == nil {
		t.Error("a body of the wrong size was written")
	}
}

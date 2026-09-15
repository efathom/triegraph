// Package features stores and serves feature vectors: KindVector
// properties as the source of truth, per-generation arenas as the serving
// copy (design 2026-09-12, §5).
package features

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"

	"triegraph/internal/exec"
)

var (
	npyShape   = regexp.MustCompile(`'shape':\s*\((\d+),\s*(\d+),?\s*\)`)
	npyDescr   = regexp.MustCompile(`'descr':\s*'([^']+)'`)
	npyFortran = regexp.MustCompile(`'fortran_order':\s*True`)
)

// ReadNPY reads a 2-D, C-ordered, little-endian float32 or float16 .npy
// (format v1.0/v2.0). Anything else is refused: this is the loader's input
// format, and a silently transposed or widened array is a wrong feature
// table with no error.
func ReadNPY(r io.Reader) (dtype exec.VecDType, rows, dims int, data []byte, err error) {
	br := bufio.NewReader(r)
	magic := make([]byte, 8)
	if _, err := io.ReadFull(br, magic); err != nil || string(magic[:6]) != "\x93NUMPY" {
		return 0, 0, 0, nil, errors.New("features: not a .npy file")
	}
	var hlen int
	switch magic[6] {
	case 1:
		var n uint16
		if err := binary.Read(br, binary.LittleEndian, &n); err != nil {
			return 0, 0, 0, nil, err
		}
		hlen = int(n)
	case 2, 3:
		var n uint32
		if err := binary.Read(br, binary.LittleEndian, &n); err != nil {
			return 0, 0, 0, nil, err
		}
		hlen = int(n)
	default:
		return 0, 0, 0, nil, fmt.Errorf("features: .npy version %d.%d not supported", magic[6], magic[7])
	}
	header := make([]byte, hlen)
	if _, err := io.ReadFull(br, header); err != nil {
		return 0, 0, 0, nil, err
	}
	if npyFortran.Match(header) {
		return 0, 0, 0, nil, errors.New("features: Fortran-ordered arrays are not supported")
	}
	dm := npyDescr.FindSubmatch(header)
	sm := npyShape.FindSubmatch(header)
	if dm == nil || sm == nil {
		return 0, 0, 0, nil, errors.New("features: .npy header is not a 2-D array")
	}
	switch string(dm[1]) {
	case "<f4":
		dtype = exec.VecFP32
	case "<f2":
		dtype = exec.VecFP16
	default:
		return 0, 0, 0, nil, fmt.Errorf("features: dtype %s is not little-endian float32 or float16", dm[1])
	}
	rows, _ = strconv.Atoi(string(sm[1]))
	dims, _ = strconv.Atoi(string(sm[2]))
	if dims <= 0 || dims > exec.MaxVectorDims {
		return 0, 0, 0, nil, fmt.Errorf("features: %d dims is outside 1..%d", dims, exec.MaxVectorDims)
	}
	data = make([]byte, rows*dims*dtype.Width())
	if _, err := io.ReadFull(br, data); err != nil {
		return 0, 0, 0, nil, fmt.Errorf("features: array body: %w", err)
	}
	return dtype, rows, dims, data, nil
}

// WriteNPY writes a 2-D array in the same format ReadNPY reads: v1.0,
// C order, header padded so the body starts 64-byte aligned, which is
// what numpy itself does.
func WriteNPY(w io.Writer, dtype exec.VecDType, rows, dims int, data []byte) error {
	if len(data) != rows*dims*dtype.Width() {
		return fmt.Errorf("features: %d bytes for a %d×%d array of width %d", len(data), rows, dims, dtype.Width())
	}
	if err := WriteNPYHeader(w, dtype, rows, dims); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

// WriteNPYHeader writes the preamble and header for a rows×dims array;
// the caller streams the body after it. For a table too big to hold.
func WriteNPYHeader(w io.Writer, dtype exec.VecDType, rows, dims int) error {
	descr := "<f4"
	if dtype == exec.VecFP16 {
		descr = "<f2"
	}
	header := fmt.Sprintf("{'descr': '%s', 'fortran_order': False, 'shape': (%d, %d), }", descr, rows, dims)
	// Preamble (magic 6 + version 2 + length 2) plus header plus the
	// newline, rounded up to 64.
	pad := (64 - (10+len(header)+1)%64) % 64
	for i := 0; i < pad; i++ {
		header += " "
	}
	header += "\n"
	var pre [10]byte
	copy(pre[:], "\x93NUMPY\x01\x00")
	binary.LittleEndian.PutUint16(pre[8:], uint16(len(header)))
	if _, err := w.Write(pre[:]); err != nil {
		return err
	}
	_, err := io.WriteString(w, header)
	return err
}

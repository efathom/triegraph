package snbgen

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
	"math/rand/v2"

	"triegraph/internal/exec"
	"triegraph/internal/features"
)

// writeFeatureFile writes an n×dims float32 .npy of standard-normal
// values. Written through a buffered writer in row order rather than
// materialised: at SF10 the Comment table is 20M rows, and 20M × 64 × 4
// bytes is 5 GB that never needs to be in memory at once.
func writeFeatureFile(f io.Writer, n int64, dims int, r *rand.Rand) (rows, bytes int64, err error) {
	cw := &countingWriter{w: bufio.NewWriterSize(f, 1<<20)}
	if err := features.WriteNPYHeader(cw, exec.VecFP32, int(n), dims); err != nil {
		return 0, 0, err
	}
	row := make([]byte, 4*dims)
	for i := int64(0); i < n; i++ {
		for d := 0; d < dims; d++ {
			binary.LittleEndian.PutUint32(row[4*d:], math.Float32bits(float32(r.NormFloat64())))
		}
		if _, err := cw.Write(row); err != nil {
			return i, cw.n, err
		}
	}
	if err := cw.w.Flush(); err != nil {
		return n, cw.n, err
	}
	return n, cw.n, nil
}

type countingWriter struct {
	w *bufio.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

package snbgen

import (
	"bufio"
	"io"
	"strconv"
	"strings"
)

// writer emits pipe-delimited rows and counts the bytes it wrote.
//
// It does no quoting, because the generator guarantees no field contains
// a pipe or a newline (vocabularies are checked at init). encoding/csv
// would quote such a field instead, and internal/ldbc reads with
// FieldsPerRecord = -1 -- so a shifted row is accepted, not rejected, and
// surfaces as a bad id millions of rows later.
type writer struct {
	w     *bufio.Writer
	n     int64
	first bool // no separator before the first field of a row
	err   error
}

func newWriter(w io.Writer) *writer {
	return &writer{w: bufio.NewWriterSize(w, 1<<20), first: true}
}

func (x *writer) field(s string) {
	if !x.first {
		x.write("|")
	}
	x.first = false
	x.write(s)
}

func (x *writer) num(v int64) { x.field(strconv.FormatInt(v, 10)) }

// row ends the current record.
func (x *writer) row() {
	x.write("\n")
	x.first = true
}

// header writes a pipe-joined header line.
func (x *writer) header(cols string) {
	x.write(cols)
	x.row()
}

func (x *writer) write(s string) {
	if x.err != nil {
		return
	}
	n, err := x.w.WriteString(s)
	x.n += int64(n)
	x.err = err
}

// bytes is how much has been written, including what is still buffered.
func (x *writer) bytes() int64 { return x.n }

func (x *writer) end() error {
	if x.err != nil {
		return x.err
	}
	return x.w.Flush()
}

// safe reports whether s can be written unquoted.
func safe(s string) bool { return !strings.ContainsAny(s, "|\r\n") }

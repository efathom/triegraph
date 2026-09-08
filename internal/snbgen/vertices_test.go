package snbgen

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func emitVertices(t *testing.T, k Kind, scale float64) []string {
	t.Helper()
	var buf bytes.Buffer
	w := newWriter(&buf)
	if _, err := writeVertexFile(w, k, counts(scale), 7); err != nil {
		t.Fatal(err)
	}
	if err := w.end(); err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
}

// The loader finds properties by header name and the id by the literal
// column "id". A header it does not recognise is a dataset it loads
// without properties and without complaint.
func TestPersonHeaderMatchesTheLoadersExpectations(t *testing.T) {
	lines := emitVertices(t, Person, 0.001)
	const want = "id|firstName|lastName|gender|birthday|locationIP|browserUsed|creationDate"
	if lines[0] != want {
		t.Fatalf("header = %q, want %q", lines[0], want)
	}
}

// length must equal len(content), or `WHERE m.length > 100` selects rows
// that do not have 100 characters in them.
func TestMessageLengthMatchesItsContent(t *testing.T) {
	for _, k := range []Kind{Post, Comment} {
		lines := emitVertices(t, k, 0.001)
		head := strings.Split(lines[0], "|")
		ci, li := slices.Index(head, "content"), slices.Index(head, "length")
		if ci < 0 || li < 0 {
			t.Fatalf("%v header %q lacks content or length", k, lines[0])
		}
		for _, ln := range lines[1:] {
			f := strings.Split(ln, "|")
			n, err := strconv.Atoi(f[li])
			if err != nil {
				t.Fatal(err)
			}
			if n != len(f[ci]) {
				t.Fatalf("%v: length %d but content is %d chars", k, n, len(f[ci]))
			}
		}
	}
}

// A pipe or a newline inside a field silently shifts every column after
// it, and the loader -- which sets FieldsPerRecord = -1 -- would accept
// the shifted row and report a bad id fifty million rows later.
func TestFieldsNeverContainTheDelimiter(t *testing.T) {
	for k := Kind(0); k < numKinds; k++ {
		lines := emitVertices(t, k, 0.001)
		want := strings.Count(lines[0], "|")
		if want == 0 {
			t.Fatalf("%v: header %q has no columns", k, lines[0])
		}
		for i, ln := range lines[1:] {
			if got := strings.Count(ln, "|"); got != want {
				t.Fatalf("%v row %d: %d separators, want %d: %q", k, i, got, want, ln)
			}
		}
	}
}

// The loader derives :City/:Country/:Company/:University from these
// columns. A value it does not recognise loses the label, and the IC3-
// and IC11-shaped bench queries return nothing at all.
func TestTypeColumnsUseTheValuesTheLoaderDerivesLabelsFrom(t *testing.T) {
	got := map[string]bool{}
	for _, k := range []Kind{Place, Organisation} {
		lines := emitVertices(t, k, 1)
		ti := slices.Index(strings.Split(lines[0], "|"), "type")
		if ti < 0 {
			t.Fatalf("%v has no type column", k)
		}
		for _, ln := range lines[1:] {
			got[strings.Split(ln, "|")[ti]] = true
		}
	}
	for _, want := range []string{"city", "country", "continent", "company", "university"} {
		if !got[want] {
			t.Errorf("no row carried type %q", want)
		}
	}
}

// Ids must be the dense range [0,n) of the kind: every edge endpoint is
// computed as an index into that range without consulting a vertex file,
// so a gap or an offset dangles.
func TestIDsAreTheDenseRange(t *testing.T) {
	for k := Kind(0); k < numKinds; k++ {
		lines := emitVertices(t, k, 0.001)
		n := counts(0.001).Of(k)
		if got := int64(len(lines) - 1); got != n {
			t.Fatalf("%v: %d rows, want %d", k, got, n)
		}
		for i, ln := range lines[1:] {
			id, err := strconv.ParseInt(strings.Split(ln, "|")[0], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			if id != int64(i) {
				t.Fatalf("%v row %d has id %d", k, i, id)
			}
		}
	}
}

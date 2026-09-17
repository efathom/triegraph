package features

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"triegraph/internal/exec"
)

func row(vals ...float32) []byte {
	b := make([]byte, 4*len(vals))
	for i, f := range vals {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	return b
}

func TestGroupBuildsSealsAndGathers(t *testing.T) {
	dir := t.TempDir()
	// Given out of order: the file holds them in vid order.
	g, err := Build(dir, 1, "emb", 3, []Row{
		{VID: 30, Data: row(5, 6)}, {VID: 10, Data: row(1, 2)}, {VID: 20, Data: row(3, 4)},
	}, exec.VecFP32, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	if r, ok := g.Row(20); !ok || !bytes.Equal(r, row(3, 4)) {
		t.Fatalf("Row(20) = %v %v", r, ok)
	}
	off, n, missing, release, err := g.Gather([]uint64{30, 10, 99})
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || missing[0] != 99 {
		t.Errorf("missing = %v, want [99]", missing)
	}
	if n != 16 {
		t.Errorf("gathered %d bytes, want 16 (two rows)", n)
	}
	if got := g.Bytes(off, n); !bytes.Equal(got, append(row(5, 6), row(1, 2)...)) {
		t.Errorf("gathered bytes = %v", got)
	}

	// The sealed file is what a sidecar mmaps: same bytes, no store --
	// INCLUDING the gathered span, which is the point of the shared
	// mapping.
	f, err := os.Open(g.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	st, _ := f.Stat()
	mm, err := syscall.Mmap(int(f.Fd()), 0, int(st.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Munmap(mm) }()
	if string(mm[:4]) != "TGFA" {
		t.Fatalf("file magic %q", mm[:4])
	}
	rowOff := 32 + 1*2*4 // header, then row 1 (vid 20)
	if !bytes.Equal(mm[rowOff:rowOff+8], row(3, 4)) {
		t.Errorf("row 1 in the file = %v", mm[rowOff:rowOff+8])
	}
	if !bytes.Equal(mm[off:off+n], append(row(5, 6), row(1, 2)...)) {
		t.Errorf("the gathered span is not visible through the file: %v", mm[off:off+n])
	}
	release()

	reopened, err := Open(g.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if r, ok := reopened.Row(30); !ok || !bytes.Equal(r, row(5, 6)) {
		t.Errorf("reopened Row(30) = %v %v", r, ok)
	}
	if reopened.Generation() != 3 || reopened.Dims() != 2 || reopened.Rows() != 3 || reopened.DType() != exec.VecFP32 {
		t.Errorf("reopened header = gen %d dims %d rows %d", reopened.Generation(), reopened.Dims(), reopened.Rows())
	}
	if _, err := os.Stat(filepath.Join(dir, "1-emb-3.arena")); err != nil {
		t.Errorf("file name: %v", err)
	}
}

func TestGroupRefusesBadRows(t *testing.T) {
	dir := t.TempDir()
	if _, err := Build(dir, 1, "emb", 1, []Row{{VID: 1, Data: row(1)}}, exec.VecFP32, 2); err == nil {
		t.Error("a row of the wrong width was accepted")
	}
	if _, err := Build(dir, 1, "emb", 1, []Row{{VID: 1, Data: row(1)}, {VID: 1, Data: row(2)}}, exec.VecFP32, 1); err == nil {
		t.Error("a duplicate vid was accepted")
	}
	if _, err := Open(filepath.Join(dir, "missing.arena")); err == nil {
		t.Error("a missing file opened")
	}
	if err := os.WriteFile(filepath.Join(dir, "junk.arena"), []byte("not a group file, really not"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(dir, "junk.arena")); err == nil {
		t.Error("junk opened")
	}
}

// The scratch region rewinds only when nothing is held; while spans are
// live a gather that does not fit is refused rather than aliased.
func TestGatherScratchNeverAliasesALiveSpan(t *testing.T) {
	// A region of exactly two rows, so two one-row spans fill it.
	g, err := build(t.TempDir(), 1, "emb", 1, []Row{{VID: 1, Data: row(1)}, {VID: 2, Data: row(2)}}, exec.VecFP32, 1, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	off1, _, _, rel1, err := g.Gather([]uint64{1})
	if err != nil {
		t.Fatal(err)
	}
	off2, _, _, rel2, err := g.Gather([]uint64{2})
	if err != nil {
		t.Fatal(err)
	}
	if off1 == off2 {
		t.Fatal("two live spans share an offset")
	}
	if _, _, _, _, err := g.Gather([]uint64{1}); !errors.Is(err, ErrScratchFull) {
		t.Fatalf("a third span with the region full: %v, want ErrScratchFull", err)
	}
	rel1()
	if _, _, _, _, err := g.Gather([]uint64{1}); !errors.Is(err, ErrScratchFull) {
		t.Fatalf("with one span still live: %v, want ErrScratchFull", err)
	}
	rel2()
	rel2() // idempotent
	off3, _, _, rel3, err := g.Gather([]uint64{1, 2})
	if err != nil || off3 != off1 {
		t.Fatalf("after every release the region should rewind: off %d err %v", off3, err)
	}
	rel3()
	if _, _, _, _, err := g.Gather([]uint64{1, 2, 1}); err == nil {
		t.Error("a gather larger than the whole region was accepted")
	}
}

// Close waits for the last reference before unmapping, so a reader that
// acquired the group keeps a valid mapping through a refresh's Close.
func TestCloseDefersUnmapToTheLastReference(t *testing.T) {
	g, err := Build(t.TempDir(), 1, "emb", 1, []Row{{VID: 1, Data: row(7)}}, exec.VecFP32, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !g.Acquire() {
		t.Fatal("could not acquire an open group")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if r, ok := g.Row(1); !ok || !bytes.Equal(r, row(7)) {
		t.Fatal("the mapping went away under a live reference")
	}
	if g.Acquire() {
		t.Error("acquired a closed group")
	}
	if _, _, _, _, err := g.Gather([]uint64{1}); err == nil {
		t.Error("gathered from a closed group")
	}
	g.Release()
	if g.buf != nil {
		t.Error("the last release did not unmap")
	}
}

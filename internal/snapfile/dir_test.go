package snapfile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newDir(t *testing.T) (*Dir, string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "snaps")
	d, err := OpenDir(p)
	if err != nil {
		t.Fatal(err)
	}
	return d, p
}

func commit(t *testing.T, d *Dir, h Header, batches ...[]byte) Descriptor {
	t.Helper()
	p, err := d.Create(h)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range batches {
		if err := p.Writer().WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	desc, err := p.Commit()
	if err != nil {
		t.Fatal(err)
	}
	return desc
}

func listing(t *testing.T, path string) []string {
	t.Helper()
	es, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

func TestACommittedCopyOpensAndReadsBack(t *testing.T) {
	d, _ := newDir(t)
	desc := commit(t, d, Header{Partition: 1, Index: 5, Term: 2}, []byte("one"), []byte("two"))
	f, release, err := d.Open(desc)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	st, _ := f.Stat()
	if uint64(st.Size()) != desc.Size {
		t.Fatalf("file is %d bytes, descriptor says %d", st.Size(), desc.Size)
	}
	got, _, err := readFile(f)
	if !errors.Is(err, io.EOF) || len(got) != 2 || string(got[1]) != "two" {
		t.Fatalf("read %q, %v", got, err)
	}
}

func readFile(f *os.File) ([][]byte, Header, error) {
	r, h, err := NewReader(f)
	if err != nil {
		return nil, h, err
	}
	var out [][]byte
	for {
		b, err := r.Next()
		if err != nil {
			return out, h, err
		}
		out = append(out, b)
	}
}

func TestAStageResumesFromItsOffset(t *testing.T) {
	src, _ := newDir(t)
	big := make([]byte, 3000)
	for i := range big {
		big[i] = byte(i * 7)
	}
	desc := commit(t, src, Header{Partition: 2, Index: 8, Term: 1}, big)
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)

	dst, dstPath := newDir(t)
	st, err := dst.Stage(desc)
	if err != nil {
		t.Fatal(err)
	}
	if st.Offset() != 0 {
		t.Fatalf("fresh stage offset %d", st.Offset())
	}
	half := int64(len(whole) / 2)
	if err := st.WriteAt(0, whole[:half], ChunkCRC(whole[:half])); err != nil {
		t.Fatal(err)
	}
	st.Close()

	dst2, err := OpenDir(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	st, err = dst2.Stage(desc)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.Offset() != half {
		t.Fatalf("resumed offset %d, want %d", st.Offset(), half)
	}
	if err := st.Finish(); err == nil {
		t.Fatal("Finish passed on a half file")
	}
	st2, err := dst2.Stage(desc)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if st2.Offset() != 0 {
		// A failed Finish discards the file so a retry starts clean.
		t.Fatalf("offset %d after a failed Finish, want 0", st2.Offset())
	}
	if err := st2.WriteAt(0, whole, ChunkCRC(whole)); err != nil {
		t.Fatal(err)
	}
	if err := st2.Finish(); err != nil {
		t.Fatal(err)
	}
	path, ok := dst2.Staged(desc)
	if !ok {
		t.Fatal("not staged after Finish")
	}
	got, _ := os.ReadFile(path)
	if string(got) != string(whole) {
		t.Fatal("staged bytes differ")
	}
}

func TestAStageCompletesInTwoHalves(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Partition: 2, Index: 8, Term: 1}, make([]byte, 5000))
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)
	half := int64(len(whole) / 2)

	dst, path := newDir(t)
	st, _ := dst.Stage(desc)
	if err := st.WriteAt(0, whole[:half], ChunkCRC(whole[:half])); err != nil {
		t.Fatal(err)
	}
	st.Close()
	dst, _ = OpenDir(path)
	st, _ = dst.Stage(desc)
	defer st.Close()
	if st.Offset() != half {
		t.Fatalf("offset %d, want %d", st.Offset(), half)
	}
	if err := st.WriteAt(half, whole[half:], ChunkCRC(whole[half:])); err != nil {
		t.Fatal(err)
	}
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, ok := dst.Staged(desc); !ok {
		t.Fatal("not staged")
	}
}

func TestAStageWithABadChunkCRCIsRefused(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Index: 1}, []byte("payload"))
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)
	dst, _ := newDir(t)
	st, _ := dst.Stage(desc)
	defer st.Close()
	if err := st.WriteAt(0, whole, ChunkCRC(whole)+1); err == nil {
		t.Fatal("a chunk with a bad crc was written")
	}
	if st.Offset() != 0 {
		t.Fatalf("offset moved to %d", st.Offset())
	}
	if err := st.WriteAt(5, whole, ChunkCRC(whole)); err == nil {
		t.Fatal("a chunk past the offset was written")
	}
}

func TestAStageWithAWrongFileIsRefusedAtFinish(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Index: 1}, []byte("payload"))
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)
	whole[len(whole)/2] ^= 1
	dst, _ := newDir(t)
	st, _ := dst.Stage(desc)
	defer st.Close()
	if err := st.WriteAt(0, whole, ChunkCRC(whole)); err != nil {
		t.Fatal(err)
	}
	if err := st.Finish(); err == nil {
		t.Fatal("a corrupt file passed Finish")
	}
	if _, ok := dst.Staged(desc); ok {
		t.Fatal("a corrupt file is staged")
	}
}

func TestAFileHeldByAReaderSurvivesRemoveAndSweep(t *testing.T) {
	d, path := newDir(t)
	desc := commit(t, d, Header{Index: 1}, []byte("x"))
	f, release, err := d.Open(desc)
	if err != nil {
		t.Fatal(err)
	}
	d.Remove(desc)
	d.Sweep(time.Now().Add(24*time.Hour), func(Descriptor) bool { return false })
	if len(listing(t, path)) != 1 {
		t.Fatalf("the held file was deleted: %v", listing(t, path))
	}
	if _, _, err := readFile(f); !errors.Is(err, io.EOF) {
		t.Fatalf("held file unreadable: %v", err)
	}
	if _, _, err := d.Open(desc); err == nil {
		t.Fatal("a removed copy opened again")
	}
	release()
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("file remains after release: %v", l)
	}
}

func TestAnUnusedCopyIsSweptButARecentOneIsNot(t *testing.T) {
	d, path := newDir(t)
	commit(t, d, Header{Index: 1}, []byte("x"))
	d.Sweep(time.Now(), func(Descriptor) bool { return false })
	if len(listing(t, path)) != 1 {
		t.Fatal("a fresh copy was swept")
	}
	d.Sweep(time.Now().Add(UnusedAfter+time.Minute), func(Descriptor) bool { return true })
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("a stale copy remains: %v", l)
	}
}

func TestAStalePartialStageIsSwept(t *testing.T) {
	d, path := newDir(t)
	live := Descriptor{Partition: 1, Index: 10, Term: 1, Size: 100}
	stale := Descriptor{Partition: 1, Index: 4, Term: 1, Size: 100}
	for _, desc := range []Descriptor{live, stale} {
		st, err := d.Stage(desc)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.WriteAt(0, []byte("abc"), ChunkCRC([]byte("abc"))); err != nil {
			t.Fatal(err)
		}
		st.Close()
	}
	d.Sweep(time.Now(), func(x Descriptor) bool { return x.Index == live.Index })
	l := listing(t, path)
	if len(l) != 1 || l[0] != live.ID()+".part" {
		t.Fatalf("directory holds %v, want only the live partial", l)
	}
}

func TestAFailedWriteLeavesNoCompleteLookingFile(t *testing.T) {
	d, path := newDir(t)
	d.wrap = func(w io.Writer) io.Writer { return &failAfter{w: w, left: 100} }
	p, err := d.Create(Header{Partition: 1, Index: 3, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	var werr error
	for range 10 {
		if werr = p.Writer().WriteBatch(make([]byte, 64)); werr != nil {
			break
		}
	}
	if _, err := p.Commit(); err == nil && werr == nil {
		t.Fatal("neither the write nor the commit failed")
	}
	p.Abort()
	d2, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("files remain: %v", l)
	}
	if _, _, err := d2.Open(Descriptor{Partition: 1, Index: 3, Term: 1}); err == nil {
		t.Fatal("a failed copy opened")
	}
}

func TestOpenDirDeletesTempFiles(t *testing.T) {
	d, path := newDir(t)
	p, _ := d.Create(Header{Index: 1})
	_ = p // abandoned without Abort, as a crash would leave it
	if _, err := OpenDir(path); err != nil {
		t.Fatal(err)
	}
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("temp files remain: %v", l)
	}
}

func TestFreeBytesAndMargin(t *testing.T) {
	free, err := FreeBytes(t.TempDir())
	if err != nil || free == 0 {
		t.Fatalf("FreeBytes = %d, %v", free, err)
	}
	if Margin(0) != 256<<20 || Margin(10<<30) != 1<<30 {
		t.Fatalf("Margin gave %d and %d", Margin(0), Margin(10<<30))
	}
}

type failAfter struct {
	w    io.Writer
	left int
}

func (f *failAfter) Write(p []byte) (int, error) {
	if len(p) > f.left {
		n, _ := f.w.Write(p[:f.left])
		f.left = 0
		return n, errors.New("disk full")
	}
	f.left -= len(p)
	return f.w.Write(p)
}

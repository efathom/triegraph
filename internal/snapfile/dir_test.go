package snapfile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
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
	defer release()
	d.Remove(desc)
	d.Sweep(time.Now().Add(24*time.Hour), func(Descriptor) bool { return false })
	if _, _, err := readFile(f); !errors.Is(err, io.EOF) {
		t.Fatalf("held file unreadable: %v", err)
	}
	if _, _, err := d.Open(desc); err == nil {
		t.Fatal("a removed copy opened again")
	}
	release()
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("file remains: %v", l)
	}
}

func TestTwoReadersEachKeepTheFileUntilTheyAreDone(t *testing.T) {
	d, _ := newDir(t)
	desc := commit(t, d, Header{Index: 1}, []byte("x"))
	f1, rel1, _ := d.Open(desc)
	f2, rel2, _ := d.Open(desc)
	d.Remove(desc)
	rel1()
	if _, _, err := readFile(f2); !errors.Is(err, io.EOF) {
		t.Fatalf("the second reader lost the file: %v", err)
	}
	rel2()
	_ = f1
}

func TestARebuiltCopyIsNotBrokenByAnOldReader(t *testing.T) {
	d, path := newDir(t)
	h := Header{Partition: 1, Index: 7, Term: 2}
	old := commit(t, d, h, []byte("old"))
	_, relOld, err := d.Open(old)
	if err != nil {
		t.Fatal(err)
	}
	d.Remove(old)
	fresh := commit(t, d, h, []byte("new"))
	f, rel, err := d.Open(fresh)
	if err != nil {
		t.Fatalf("the rebuilt copy does not open: %v", err)
	}
	defer rel()
	relOld()
	if got, _, err := readFile(f); !errors.Is(err, io.EOF) || string(got[0]) != "new" {
		t.Fatalf("rebuilt copy reads %q, %v", got, err)
	}
	if l := listing(t, path); len(l) != 1 {
		t.Fatalf("the old reader's release removed the new copy: %v", l)
	}
	if _, rel2, err := d.Open(fresh); err != nil {
		t.Fatal(err)
	} else {
		rel2()
	}
}

func TestACopyReleasedLateIsNotSweptAtOnce(t *testing.T) {
	d, _ := newDir(t)
	t0 := time.Now().Add(time.Hour)
	d.clock = func() time.Time { return t0 }
	desc := commit(t, d, Header{Index: 1}, []byte("x"))
	_, release, _ := d.Open(desc)
	d.clock = func() time.Time { return t0.Add(30 * time.Minute) }
	release()
	d.Sweep(t0.Add(35*time.Minute), func(Descriptor) bool { return true })
	if _, rel, err := d.Open(desc); err != nil {
		t.Fatalf("a copy released five minutes ago was swept: %v", err)
	} else {
		rel()
	}
}

func TestANilKeepSweepsEveryPartial(t *testing.T) {
	d, path := newDir(t)
	st, _ := d.Stage(Descriptor{Index: 1, Size: 10})
	st.Close()
	d.Sweep(time.Now(), nil)
	if l := listing(t, path); len(l) != 0 {
		t.Fatalf("files remain: %v", l)
	}
}

func TestAPartForADifferentCopyOfTheSameIDStartsOver(t *testing.T) {
	d, _ := newDir(t)
	a := Descriptor{Partition: 1, Index: 3, Term: 1, Size: 100, CRC: 1}
	b := Descriptor{Partition: 1, Index: 3, Term: 1, Size: 100, CRC: 2}
	st, _ := d.Stage(a)
	if err := st.WriteAt(0, []byte("abc"), ChunkCRC([]byte("abc"))); err != nil {
		t.Fatal(err)
	}
	st.Close()
	st, err := d.Stage(b)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.Offset() != 0 {
		t.Fatalf("resumed a stale partial at %d", st.Offset())
	}
	if _, ok := d.Staged(a); ok {
		t.Fatal("Staged matched on a partial")
	}
}

func TestAStagedCopyWithADifferentCRCIsNotStaged(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Index: 1}, []byte("payload"))
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)
	dst, _ := newDir(t)
	st, _ := dst.Stage(desc)
	defer st.Close()
	_ = st.WriteAt(0, whole, ChunkCRC(whole))
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	other := desc
	other.CRC++
	if _, ok := dst.Staged(other); ok {
		t.Fatal("Staged matched a different crc")
	}
}

func TestATornTailIsCutBackToTheSyncedOffset(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Index: 1}, make([]byte, 4000))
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
	parts, _ := filepath.Glob(filepath.Join(path, "*.part"))
	if len(parts) != 1 {
		t.Fatalf("parts: %v", parts)
	}
	pf, _ := os.OpenFile(parts[0], os.O_WRONLY|os.O_APPEND, 0)
	_, _ = pf.Write([]byte("torn garbage"))
	_ = pf.Close()

	dst, _ = OpenDir(path)
	st, err := dst.Stage(desc)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.Offset() != half {
		t.Fatalf("offset %d, want the synced %d", st.Offset(), half)
	}
	if err := st.WriteAt(half, whole[half:], ChunkCRC(whole[half:])); err != nil {
		t.Fatal(err)
	}
	if err := st.Finish(); err != nil {
		t.Fatalf("Finish after a torn tail: %v", err)
	}
}

func TestAStageSyncsItsOffsetAsItGoes(t *testing.T) {
	defer func(old int64) { StageSyncBytes = old }(StageSyncBytes)
	StageSyncBytes = 100
	desc := Descriptor{Index: 1, Size: 1000}
	d, path := newDir(t)
	st, _ := d.Stage(desc)
	chunk := make([]byte, 100)
	for i := range 3 {
		if err := st.WriteAt(int64(i*100), chunk, ChunkCRC(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	// No Close: a crash. The offset must have been persisted along the way.
	d2, _ := OpenDir(path)
	st2, _ := d2.Stage(desc)
	defer st2.Close()
	if st2.Offset() < 200 {
		t.Fatalf("resumed at %d after a crash, want at least 200", st2.Offset())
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
	for _, name := range listing(t, path) {
		if strings.HasPrefix(name, stale.ID()+".") {
			t.Fatalf("stale file %s survived the sweep", name)
		}
	}
	if parts, _ := filepath.Glob(filepath.Join(path, live.ID()+".*.part")); len(parts) != 1 {
		t.Fatalf("the live partial is gone: %v", listing(t, path))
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

func TestStagingAnotherCopyKeepsAnExistingStagedFile(t *testing.T) {
	src, _ := newDir(t)
	a := commit(t, src, Header{Partition: 1, Index: 3, Term: 1}, []byte("payload"))
	f, release, _ := src.Open(a)
	defer release()
	whole, _ := io.ReadAll(f)
	dst, path := newDir(t)
	st, err := dst.Stage(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.WriteAt(0, whole, ChunkCRC(whole)); err != nil {
		t.Fatal(err)
	}
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	st.Close()
	b := a
	b.CRC++
	st2, err := dst.Stage(b)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if _, ok := dst.Staged(a); !ok {
		t.Fatalf("staging another copy deleted the staged one: %v", listing(t, path))
	}
}

func TestVerifiedCountsTheBytesFinishChecked(t *testing.T) {
	src, _ := newDir(t)
	a := commit(t, src, Header{Partition: 1, Index: 3, Term: 1}, []byte("payload"))
	f, release, err := src.Open(a)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	whole, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	dst, _ := newDir(t)
	st, err := dst.Stage(a)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.WriteAt(0, whole, ChunkCRC(whole)); err != nil {
		t.Fatal(err)
	}
	if v := st.Verified(); v != 0 {
		t.Errorf("verified %d before Finish", v)
	}
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if v := st.Verified(); v != int64(len(whole)) {
		t.Errorf("verified %d after Finish, want %d", v, len(whole))
	}
}

// Held is what a resumed Stage would start from, read without opening one:
// nothing for an unknown copy, the synced offset of a partial with a torn
// tail, and the whole size of a staged copy.
func TestHeldIsWhatAResumeWouldStartFrom(t *testing.T) {
	src, _ := newDir(t)
	desc := commit(t, src, Header{Index: 1}, make([]byte, 4000))
	f, release, _ := src.Open(desc)
	defer release()
	whole, _ := io.ReadAll(f)
	half := int64(len(whole) / 2)

	dst, path := newDir(t)
	if got, err := dst.Held(desc); err != nil || got != 0 {
		t.Fatalf("Held of an unknown copy = %d, %v; want 0", got, err)
	}
	st, _ := dst.Stage(desc)
	if err := st.WriteAt(0, whole[:half], ChunkCRC(whole[:half])); err != nil {
		t.Fatal(err)
	}
	st.Close()
	parts, _ := filepath.Glob(filepath.Join(path, "*.part"))
	pf, _ := os.OpenFile(parts[0], os.O_WRONLY|os.O_APPEND, 0)
	_, _ = pf.Write([]byte("torn garbage"))
	_ = pf.Close()
	if got, err := dst.Held(desc); err != nil || got != half {
		t.Fatalf("Held of a torn partial = %d, %v; want the synced %d", got, err, half)
	}

	st, _ = dst.Stage(desc)
	if err := st.WriteAt(half, whole[half:], ChunkCRC(whole[half:])); err != nil {
		t.Fatal(err)
	}
	if err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if got, err := dst.Held(desc); err != nil || uint64(got) != desc.Size { //nolint:gosec // test sizes are small
		t.Fatalf("Held of a staged copy = %d, %v; want %d", got, err, desc.Size)
	}
}

// A receiver keeps only the newest copy of a partition: a newer one
// replaces the older partials and staged files, which could never be
// installed and would otherwise hold their disk until a newer copy
// installed -- which, on a disk too small for both, never happens. A staged
// file keepStaged vouches for (an install may still read it) stays, as do
// other partitions' files and the finished copies this node sends.
func TestANewerCopySupersedesTheOlderOnesOfItsPartition(t *testing.T) {
	d, path := newDir(t)
	stage := func(desc Descriptor, finish bool) {
		t.Helper()
		st, err := d.Stage(desc)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		p := make([]byte, desc.Size)
		if !finish {
			p = p[:desc.Size/2]
		}
		if err := st.WriteAt(0, p, ChunkCRC(p)); err != nil {
			t.Fatal(err)
		}
		if finish {
			if err := st.Finish(); err != nil {
				t.Fatal(err)
			}
		}
	}
	zeros := func(desc Descriptor) Descriptor {
		desc.CRC = ChunkCRC(make([]byte, desc.Size))
		return desc
	}
	oldPart := Descriptor{Partition: 1, Index: 4, Term: 1, Size: 100}
	oldStaged := zeros(Descriptor{Partition: 1, Index: 5, Term: 1, Size: 100})
	installing := zeros(Descriptor{Partition: 1, Index: 6, Term: 1, Size: 100})
	other := Descriptor{Partition: 2, Index: 3, Term: 1, Size: 100}
	stage(oldPart, false)
	stage(oldStaged, true)
	stage(installing, true)
	stage(other, false)
	sent := commit(t, d, Header{Partition: 1, Index: 2, Term: 1}, []byte("x"))

	newer := Descriptor{Partition: 1, Index: 9, Term: 2, Size: 100}
	d.Supersede(newer, func(x Descriptor) bool { return x.Index == installing.Index })

	has := func(desc Descriptor) bool {
		m, _ := filepath.Glob(filepath.Join(path, desc.ID()+".*"))
		return len(m) > 0
	}
	if has(oldPart) {
		t.Errorf("the older partial survived: %v", listing(t, path))
	}
	if has(oldStaged) {
		t.Errorf("the older staged copy survived: %v", listing(t, path))
	}
	if _, ok := d.Staged(installing); !ok {
		t.Errorf("a staged copy an install may still read was deleted: %v", listing(t, path))
	}
	if !has(other) {
		t.Errorf("another partition's partial was deleted: %v", listing(t, path))
	}
	if _, err := os.Stat(filepath.Join(path, sent.ID()+extSnap)); err != nil {
		t.Errorf("a finished copy this node sends was deleted: %v", listing(t, path))
	}

	// An older copy arriving later replaces nothing newer than itself.
	stage(newer, false)
	d.Supersede(oldPart, nil)
	if !has(newer) {
		t.Errorf("an older copy deleted a newer partial: %v", listing(t, path))
	}
}

// Copies are ordered by (term, index), as raft orders leaders: a copy from
// a later term replaces one from an earlier term even at a higher index,
// and a copy from an earlier term replaces nothing of a later one.
func TestSupersedeOrdersCopiesByTermThenIndex(t *testing.T) {
	d, path := newDir(t)
	stage := func(desc Descriptor) {
		t.Helper()
		st, err := d.Stage(desc)
		if err != nil {
			t.Fatal(err)
		}
		p := make([]byte, desc.Size/2)
		if err := st.WriteAt(0, p, ChunkCRC(p)); err != nil {
			t.Fatal(err)
		}
		st.Close()
	}
	has := func(desc Descriptor) bool {
		m, _ := filepath.Glob(filepath.Join(path, desc.ID()+".*"))
		return len(m) > 0
	}
	oldTerm := Descriptor{Partition: 1, Index: 12, Term: 1, Size: 100}
	newTerm := Descriptor{Partition: 1, Index: 9, Term: 2, Size: 100}

	stage(newTerm)
	d.Supersede(oldTerm, nil)
	if !has(newTerm) {
		t.Errorf("a copy from an earlier term, at a higher index, deleted one from a later term: %v", listing(t, path))
	}
	stage(oldTerm)
	d.Supersede(newTerm, nil)
	if has(oldTerm) {
		t.Errorf("a copy from a later term left one from an earlier term: %v", listing(t, path))
	}
}

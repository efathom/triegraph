package snapfile

import (
	"bufio"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// File name suffixes. A copy being written is .tmp and a finished one is
// .snap. A copy being received is .part and, once verified whole, .staged.
const (
	extTmp    = ".tmp"
	extSnap   = ".snap"
	extPart   = ".part"
	extStaged = ".staged"
)

// ChunkCRC is the checksum that travels with each chunk on the wire.
func ChunkCRC(p []byte) uint32 { return crc32.Checksum(p, castagnoli) }

// FreeBytes reports the space an unprivileged writer can still use on the
// filesystem holding path.
func FreeBytes(path string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil //nolint:gosec // both are non-negative
}

// Margin is the free space that must remain after a copy of the given size
// lands, so receiving it cannot fill the disk.
func Margin(size uint64) uint64 { return max(256<<20, size/10) }

// entry tracks one copy file that readers may hold.
type entry struct {
	refs     int
	removed  bool
	lastOpen time.Time
}

// Dir is a directory of copy files, shared by the sender side (finished
// copies) and the receiver side (copies being staged).
type Dir struct {
	path string
	mu   sync.Mutex
	ents map[string]*entry
	// wrap lets a test interpose on the bytes headed for a new copy's file.
	wrap func(io.Writer) io.Writer
}

// OpenDir creates the directory if needed and deletes leftover .tmp files: a
// .tmp is by definition a copy whose writer never finished, so it can never
// become valid.
func OpenDir(path string) (*Dir, error) {
	if err := os.MkdirAll(path, 0o755); err != nil {
		return nil, err
	}
	tmps, err := filepath.Glob(filepath.Join(path, "*"+extTmp))
	if err != nil {
		return nil, err
	}
	for _, p := range tmps {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return &Dir{path: path, ents: map[string]*entry{}}, nil
}

func (d *Dir) file(id, ext string) string { return filepath.Join(d.path, id+ext) }

// syncDir makes renames and deletes in the directory durable.
func (d *Dir) syncDir() error {
	f, err := os.Open(d.path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// Pending is a copy being written. It is invisible to Open until Commit.
type Pending struct {
	dir  *Dir
	id   string
	f    *os.File
	buf  *bufio.Writer
	w    *Writer
	done bool
}

// Create starts a copy for the state the header describes.
func (d *Dir) Create(h Header) (*Pending, error) {
	id := Descriptor{Partition: h.Partition, Index: h.Index, Term: h.Term}.ID()
	f, err := os.OpenFile(d.file(id, extTmp), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	p := &Pending{dir: d, id: id, f: f}
	var dst io.Writer = f
	if d.wrap != nil {
		dst = d.wrap(dst)
	}
	p.buf = bufio.NewWriterSize(dst, 1<<20)
	if p.w, err = NewWriter(p.buf, h); err != nil {
		p.Abort()
		return nil, err
	}
	return p, nil
}

// Writer is where the copy's batches go.
func (p *Pending) Writer() *Writer { return p.w }

// Commit finishes the copy and makes it visible. The file is fsynced before
// the rename and the directory after it, so a crash leaves either no copy or
// a complete one, never a complete-looking partial.
func (p *Pending) Commit() (Descriptor, error) {
	if p.done {
		return Descriptor{}, errors.New("snapfile: pending copy already finished")
	}
	size, crc, err := p.w.Close()
	if err == nil {
		err = p.buf.Flush()
	}
	if err == nil {
		err = p.f.Sync()
	}
	if err != nil {
		return Descriptor{}, err
	}
	if err := p.f.Close(); err != nil {
		return Descriptor{}, err
	}
	p.done = true
	if err := os.Rename(p.dir.file(p.id, extTmp), p.dir.file(p.id, extSnap)); err != nil {
		_ = os.Remove(p.dir.file(p.id, extTmp))
		return Descriptor{}, err
	}
	if err := p.dir.syncDir(); err != nil {
		return Descriptor{}, err
	}
	h := p.w.header
	return Descriptor{Partition: h.Partition, Index: h.Index, Term: h.Term, Size: size, CRC: crc, Managed: h.Managed}, nil
}

// Abort discards the copy. It is safe after a failed Commit and a no-op after
// a successful one.
func (p *Pending) Abort() {
	if p.done {
		return
	}
	p.done = true
	_ = p.f.Close()
	_ = os.Remove(p.dir.file(p.id, extTmp))
}

// Open returns the copy for reading. The file is not deleted while release
// has not been called, even if Remove or Sweep runs meanwhile.
func (d *Dir) Open(desc Descriptor) (f *os.File, release func(), err error) {
	id := desc.ID()
	d.mu.Lock()
	defer d.mu.Unlock()
	e := d.ents[id]
	if e != nil && e.removed {
		return nil, nil, fmt.Errorf("snapfile: copy %s was removed", id)
	}
	f, err = os.Open(d.file(id, extSnap))
	if err != nil {
		return nil, nil, err
	}
	if e == nil {
		e = &entry{}
		d.ents[id] = e
	}
	e.refs++
	e.lastOpen = time.Now()
	var once sync.Once
	return f, func() {
		once.Do(func() {
			_ = f.Close()
			d.mu.Lock()
			defer d.mu.Unlock()
			e.refs--
			if e.refs == 0 && e.removed {
				_ = os.Remove(d.file(id, extSnap))
				delete(d.ents, id)
			}
		})
	}, nil
}

// removeCopyLocked deletes a finished copy now, or marks it for deletion by
// its last reader.
func (d *Dir) removeCopyLocked(id string) {
	if e := d.ents[id]; e != nil && e.refs > 0 {
		e.removed = true
		return
	}
	delete(d.ents, id)
	_ = os.Remove(d.file(id, extSnap))
}

// Remove deletes everything held for the copy: the finished file, once no
// reader holds it, and any staging files.
func (d *Dir) Remove(desc Descriptor) {
	id := desc.ID()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.removeCopyLocked(id)
	_ = os.Remove(d.file(id, extPart))
	_ = os.Remove(d.file(id, extStaged))
}

// Sweep deletes finished copies nobody has opened for UnusedAfter, skipping
// any a reader holds, and staging files for ids keep rejects. Only the id
// fields of the Descriptor passed to keep are set.
func (d *Dir) Sweep(now time.Time, keep func(Descriptor) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	es, err := os.ReadDir(d.path)
	if err != nil {
		return
	}
	for _, de := range es {
		name := de.Name()
		ext := filepath.Ext(name)
		id := strings.TrimSuffix(name, ext)
		switch ext {
		case extSnap:
			e := d.ents[id]
			if e != nil && e.refs > 0 {
				continue
			}
			last := time.Time{}
			if e != nil {
				last = e.lastOpen
			}
			if info, err := de.Info(); err == nil && info.ModTime().After(last) {
				last = info.ModTime()
			}
			if now.Sub(last) > UnusedAfter {
				d.removeCopyLocked(id)
			}
		case extPart, extStaged:
			var desc Descriptor
			if _, err := fmt.Sscanf(id, "%d-%d-%d", &desc.Partition, &desc.Index, &desc.Term); err != nil || !keep(desc) {
				_ = os.Remove(filepath.Join(d.path, name))
			}
		}
	}
}

// Stage is a copy being received. It holds a .part file that grows in order,
// so an interrupted transfer resumes from Offset.
type Stage struct {
	dir   *Dir
	desc  Descriptor
	f     *os.File
	done  bool // already staged before this Stage was opened
	final bool
}

// Stage opens or resumes the receiving side of a copy. If the copy is
// already staged, the returned Stage reports it complete.
func (d *Dir) Stage(desc Descriptor) (*Stage, error) {
	s := &Stage{dir: d, desc: desc}
	if _, ok := d.Staged(desc); ok {
		s.done = true
		return s, nil
	}
	f, err := os.OpenFile(d.file(desc.ID(), extPart), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	return s, nil
}

// Offset is how many bytes are already held; the sender resumes from there.
func (s *Stage) Offset() int64 {
	if s.done {
		return int64(s.desc.Size)
	}
	st, err := s.f.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

// WriteAt stores one chunk after checking it against its checksum. Chunks
// must arrive in order: off may not be past Offset, since a hole could never
// be verified until Finish.
func (s *Stage) WriteAt(off int64, p []byte, crc uint32) error {
	if s.done {
		return errors.New("snapfile: copy is already staged")
	}
	if ChunkCRC(p) != crc {
		return errors.New("snapfile: chunk checksum mismatch")
	}
	if off < 0 || off > s.Offset() {
		return fmt.Errorf("snapfile: chunk at %d leaves a gap after %d", off, s.Offset())
	}
	if uint64(off)+uint64(len(p)) > s.desc.Size {
		return errors.New("snapfile: chunk runs past the copy's size")
	}
	_, err := s.f.WriteAt(p, off)
	return err
}

// Finish checks the whole file against the descriptor, fsyncs it and renames
// it to .staged. A file that fails the check is deleted, so a retry restarts
// clean rather than resuming from bytes that cannot be trusted.
func (s *Stage) Finish() error {
	if s.done || s.final {
		return nil
	}
	if err := s.verify(); err != nil {
		_ = s.f.Close()
		s.final = true
		_ = os.Remove(s.dir.file(s.desc.ID(), extPart))
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	id := s.desc.ID()
	if err := os.Rename(s.dir.file(id, extPart), s.dir.file(id, extStaged)); err != nil {
		return err
	}
	s.final = true
	return s.dir.syncDir()
}

func (s *Stage) verify() error {
	st, err := s.f.Stat()
	if err != nil {
		return err
	}
	if uint64(st.Size()) != s.desc.Size {
		return fmt.Errorf("snapfile: staged %d bytes, descriptor says %d", st.Size(), s.desc.Size)
	}
	h := crc32.New(castagnoli)
	if _, err := io.Copy(h, io.NewSectionReader(s.f, 0, st.Size())); err != nil {
		return err
	}
	if h.Sum32() != s.desc.CRC {
		return errors.New("snapfile: staged file checksum does not match the descriptor")
	}
	return nil
}

// Close releases the file handle. Staged bytes stay for a later resume.
func (s *Stage) Close() {
	if s.f != nil {
		_ = s.f.Close()
	}
}

// Staged returns the path of the verified, complete copy, if there is one.
func (d *Dir) Staged(desc Descriptor) (path string, ok bool) {
	p := d.file(desc.ID(), extStaged)
	st, err := os.Stat(p)
	if err != nil || uint64(st.Size()) != desc.Size {
		return "", false
	}
	return p, true
}

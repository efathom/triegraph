package snapfile

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
	// extOff marks the sidecar that records how much of a .part is durable.
	extOff = ".off"
)

// StageSyncBytes is how much a Stage writes between fsyncs of its .part file.
// A power loss costs at most this much of an interrupted transfer. It is a
// variable so that tests can shrink it.
var StageSyncBytes int64 = 64 << 20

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

// DiskBytes reports the size of the filesystem holding path and the space
// an unprivileged writer can still use on it.
func DiskBytes(path string) (capacity, free uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := uint64(st.Bsize) //nolint:gosec // never negative
	return st.Blocks * bs, st.Bavail * bs, nil
}

// Margin is the free space that must remain after a copy of the given size
// lands, so receiving it cannot fill the disk.
func Margin(size uint64) uint64 { return max(256<<20, size/10) }

// entry tracks one copy file that readers may hold.
type entry struct {
	refs     int
	lastOpen time.Time
}

// Dir is a directory of copy files, shared by the sender side (finished
// copies) and the receiver side (copies being staged).
type Dir struct {
	path string
	mu   sync.Mutex
	ents map[string]*entry
	// wrap lets a test interpose on the bytes headed for a new copy's file.
	wrap  func(io.Writer) io.Writer
	clock func() time.Time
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
	return &Dir{path: path, ents: map[string]*entry{}, clock: time.Now}, nil
}

func (d *Dir) file(id, ext string) string { return filepath.Join(d.path, id+ext) }

// stageFile names the staging file of one specific copy. Size and CRC are in
// the name so a partial built for different bytes under the same id (the
// leader rebuilt the copy) is never resumed.
func (d *Dir) stageFile(desc Descriptor, ext string) string {
	return d.file(fmt.Sprintf("%s.%d.%08x", desc.ID(), desc.Size, desc.CRC), ext)
}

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
		// Not knowing the rename is durable, the copy is not offered: leaving
		// the file would orphan it, since Abort is a no-op after this point.
		_ = os.Remove(p.dir.file(p.id, extSnap))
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

// Open returns the copy for reading. Remove and Sweep unlink the name at
// once, but the open file stays readable until release is called, so a
// transfer in flight is never cut short and a copy rebuilt under the same id
// is never affected by the old reader.
func (d *Dir) Open(desc Descriptor) (f *os.File, release func(), err error) {
	id := desc.ID()
	d.mu.Lock()
	defer d.mu.Unlock()
	f, err = os.Open(d.file(id, extSnap))
	if err != nil {
		return nil, nil, err
	}
	e := d.ents[id]
	if e == nil {
		e = &entry{}
		d.ents[id] = e
	}
	e.refs++
	e.lastOpen = d.clock()
	var once sync.Once
	return f, func() {
		once.Do(func() {
			_ = f.Close()
			d.mu.Lock()
			defer d.mu.Unlock()
			e.refs--
			// The clock restarts at release: a long transfer must not leave
			// the copy looking idle the moment it ends.
			e.lastOpen = d.clock()
			if e.refs == 0 && d.ents[id] == e {
				if _, err := os.Stat(d.file(id, extSnap)); err != nil {
					delete(d.ents, id)
				}
			}
		})
	}, nil
}

// removeCopyLocked unlinks a finished copy. Readers that already hold it keep
// their open files.
func (d *Dir) removeCopyLocked(id string) {
	if e := d.ents[id]; e != nil && e.refs == 0 {
		delete(d.ents, id)
	}
	_ = os.Remove(d.file(id, extSnap))
}

// removeStageLocked deletes every staging file for the id, whatever bytes it
// was built for.
func (d *Dir) removeStageLocked(id string) {
	for _, ext := range []string{extPart, extStaged, extPart + extOff} {
		old, _ := filepath.Glob(filepath.Join(d.path, id+".*"+ext))
		for _, p := range old {
			_ = os.Remove(p)
		}
	}
}

// Remove deletes everything held for the copy: the finished file name and any
// staging files.
func (d *Dir) Remove(desc Descriptor) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.removeCopyLocked(desc.ID())
	d.removeStageLocked(desc.ID())
}

// Sweep deletes finished copies nobody has opened for UnusedAfter, skipping
// any a reader holds, and staging files for ids keep rejects. Only the id
// fields of the Descriptor passed to keep are set. A nil keep rejects every id.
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
			if _, err := fmt.Sscanf(id, "%d-%d-%d", &desc.Partition, &desc.Index, &desc.Term); err != nil || keep == nil || !keep(desc) {
				_ = os.Remove(filepath.Join(d.path, name))
				if ext == extPart {
					_ = os.Remove(filepath.Join(d.path, name+extOff))
				}
			}
		case extOff:
			if _, err := os.Stat(filepath.Join(d.path, strings.TrimSuffix(name, extOff))); err != nil {
				_ = os.Remove(filepath.Join(d.path, name))
			}
		}
	}
}

// Supersede deletes the partials and staged files of desc's partition that
// are older than desc, the copy about to be received, in (term, index)
// order. A receiver keeps only
// the newest copy of a partition: an older one can never be installed once a
// newer has arrived, and left on disk it would count against the newer
// one's space -- on a disk with room for one copy, for good. A staged file
// keepStaged accepts stays, since an install that was cut off may still read
// it; a nil keepStaged keeps none. Finished copies this node sends are not
// touched.
func (d *Dir) Supersede(desc Descriptor, keepStaged func(Descriptor) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	es, err := os.ReadDir(d.path)
	if err != nil {
		return
	}
	for _, de := range es {
		name := de.Name()
		ext := filepath.Ext(name)
		if ext != extPart && ext != extStaged && ext != extOff {
			continue
		}
		var x Descriptor
		if _, err := fmt.Sscanf(name, "%d-%d-%d", &x.Partition, &x.Index, &x.Term); err != nil {
			continue
		}
		// Ordered as raft orders leaders: by term, then by index. A copy
		// from a later term replaces one from an earlier term whatever its
		// index, since the earlier leader's copy can no longer be installed.
		older := x.Term < desc.Term || x.Term == desc.Term && x.Index < desc.Index
		if x.Partition != desc.Partition || !older {
			continue
		}
		if ext == extStaged && keepStaged != nil && keepStaged(x) {
			continue
		}
		_ = os.Remove(filepath.Join(d.path, name))
	}
}

// Stage is a copy being received. It holds a .part file that grows in order,
// so an interrupted transfer resumes from Offset.
//
// Alongside the .part is a small .off file recording how much of it is known
// durable. After a crash anything past that offset may be torn, so a resumed
// Stage cuts the file back to it and the sender resends the rest.
type Stage struct {
	dir    *Dir
	desc   Descriptor
	f      *os.File
	done   bool // already staged before this Stage was opened
	final  bool
	size   int64
	synced int64
	// verified is how many bytes Finish has checked so far. It is read from
	// another goroutine while Finish runs, so a caller can tell a slow disk
	// from a hung one.
	verified atomic.Int64
}

// Stage opens or resumes the receiving side of a copy. If the copy is
// already staged, the returned Stage reports it complete. A partial left
// by a different copy of the same id is discarded; a staged file never is,
// since a later install may still point at it.
func (d *Dir) Stage(desc Descriptor) (*Stage, error) {
	s := &Stage{dir: d, desc: desc}
	if _, ok := d.Staged(desc); ok {
		s.done = true
		return s, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ext := range []string{extPart, extPart + extOff} {
		old, _ := filepath.Glob(filepath.Join(d.path, desc.ID()+".*"+ext))
		for _, p := range old {
			if p != d.stageFile(desc, ext) {
				_ = os.Remove(p)
			}
		}
	}
	f, err := os.OpenFile(d.stageFile(desc, extPart), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	s.synced = min(s.readSynced(), st.Size())
	if st.Size() != s.synced {
		if err := f.Truncate(s.synced); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	s.size = s.synced
	return s, nil
}

func (s *Stage) offFile() string { return s.dir.stageFile(s.desc, extPart+extOff) }

// readSynced returns the recorded durable offset, or 0 if there is none or it
// does not check out.
func (s *Stage) readSynced() int64 {
	b, err := os.ReadFile(s.offFile())
	if err != nil || len(b) != 12 {
		return 0
	}
	if crc32.Checksum(b[:8], castagnoli) != binary.LittleEndian.Uint32(b[8:]) {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(b)) //nolint:gosec // bounded by the file size by the caller
}

// persist makes everything written so far durable and records the offset.
// The data is synced before the offset is written, so the record never claims
// more than the disk holds.
func (s *Stage) persist() error {
	if err := s.f.Sync(); err != nil {
		return err
	}
	b := binary.LittleEndian.AppendUint64(nil, uint64(s.size)) //nolint:gosec // size is never negative
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	f, err := os.OpenFile(s.offFile(), os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(b, 0)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	s.synced = s.size
	return nil
}

// Offset is how many bytes are already held; the sender resumes from there.
func (s *Stage) Offset() int64 {
	if s.done {
		return int64(s.desc.Size) //nolint:gosec // sizes fit in int64
	}
	return s.size
}

// WriteAt stores one chunk after checking it against its checksum. Chunks
// must arrive in order: off may not be past Offset, since a hole could never
// be verified until Finish.
func (s *Stage) WriteAt(off int64, p []byte, crc uint32) error {
	if s.done || s.final {
		return errors.New("snapfile: copy is already staged")
	}
	if ChunkCRC(p) != crc {
		return errors.New("snapfile: chunk checksum mismatch")
	}
	if off < 0 || off > s.size {
		return fmt.Errorf("snapfile: chunk at %d leaves a gap after %d", off, s.size)
	}
	if uint64(off)+uint64(len(p)) > s.desc.Size { //nolint:gosec // off is checked non-negative
		return errors.New("snapfile: chunk runs past the copy's size")
	}
	if _, err := s.f.WriteAt(p, off); err != nil {
		return err
	}
	s.size = max(s.size, off+int64(len(p)))
	if s.size-s.synced >= StageSyncBytes {
		return s.persist()
	}
	return nil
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
		_ = os.Remove(s.dir.stageFile(s.desc, extPart))
		_ = os.Remove(s.offFile())
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(s.dir.stageFile(s.desc, extPart), s.dir.stageFile(s.desc, extStaged)); err != nil {
		return err
	}
	_ = os.Remove(s.offFile())
	s.final = true
	_ = s.f.Close()
	return s.dir.syncDir()
}

func (s *Stage) verify() error {
	if uint64(s.size) != s.desc.Size { //nolint:gosec // size is never negative
		return fmt.Errorf("snapfile: staged %d bytes, descriptor says %d", s.size, s.desc.Size)
	}
	h := crc32.New(castagnoli)
	if _, err := io.Copy(io.MultiWriter(h, verifyCount{s}), io.NewSectionReader(s.f, 0, s.size)); err != nil {
		return err
	}
	if h.Sum32() != s.desc.CRC {
		return errors.New("snapfile: staged file checksum does not match the descriptor")
	}
	return nil
}

// verifyCount counts the bytes verify has hashed.
type verifyCount struct{ s *Stage }

func (c verifyCount) Write(p []byte) (int, error) {
	c.s.verified.Add(int64(len(p)))
	return len(p), nil
}

// Verified is how many bytes Finish has checked so far: it rises while the
// file is read back, and stays put if the disk stops answering.
func (s *Stage) Verified() int64 { return s.verified.Load() }

// Close makes what was received durable and releases the file, so an orderly
// stop resumes exactly where it ended.
func (s *Stage) Close() {
	if s.f == nil || s.final {
		return
	}
	_ = s.persist()
	_ = s.f.Close()
	s.f = nil
}

// Discard gives up on the copy: the file is closed and the partial and its
// offset deleted, so nothing is left to resume. It is for a copy that cannot
// fit on the disk, whose partial would only hold space it cannot finish in.
// A copy that was already staged, or that Finish has staged, is kept.
func (s *Stage) Discard() {
	if s.done || s.final {
		return
	}
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
	s.final = true
	_ = os.Remove(s.dir.stageFile(s.desc, extPart))
	_ = os.Remove(s.offFile())
}

// Staged returns the path of the verified, complete copy, if there is one.
func (d *Dir) Staged(desc Descriptor) (path string, ok bool) {
	p := d.stageFile(desc, extStaged)
	st, err := os.Stat(p)
	if err != nil || uint64(st.Size()) != desc.Size { //nolint:gosec // size is never negative
		return "", false
	}
	return p, true
}

// Held is how many bytes of the copy are already on disk here: its size if
// it is staged, else what a resumed Stage would start from -- the partial's
// synced offset, the torn tail past it not counted -- and 0 for a copy
// never staged. It opens nothing, so a receiver can charge a resume for
// only the bytes still to come before it commits to staging.
func (d *Dir) Held(desc Descriptor) (int64, error) {
	if _, ok := d.Staged(desc); ok {
		return int64(desc.Size), nil //nolint:gosec // sizes fit in int64
	}
	st, err := os.Stat(d.stageFile(desc, extPart))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return min((&Stage{dir: d, desc: desc}).readSynced(), st.Size()), nil
}

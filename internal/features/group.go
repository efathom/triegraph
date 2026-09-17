package features

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"golang.org/x/sys/unix"

	"triegraph/internal/exec"
)

const (
	groupMagic     = "TGFA"
	groupVersion   = 1
	groupHeaderLen = 32
)

// ErrScratchFull means every byte of the gather region is held by an
// unreleased span. A caller retries once earlier spans are released; it
// is never silently served a span that aliases someone else's.
var ErrScratchFull = errors.New("features: gather scratch is full; release earlier spans")

// Row is one vertex's feature row as stored in its KindVector property.
type Row struct {
	VID  uint64
	Data []byte
}

// Group is one (partition, group, generation) of features, sealed in a
// file:
//
//	[magic "TGFA" 4][version u32][rows u32][dims u32][dtype u8][pad 3][generation u64][pad 8]
//	rows × dims × width bytes          the rows, in vid order
//	rows × 8 bytes                     the vid index, ascending
//	scratchLen(rows × dims × width)    gather scratch
//
// The file is mapped MAP_SHARED, read-write, and that mapping is the
// arena: a Row is a view into it and a Gather copies into the scratch
// region at the tail. So a same-host sidecar that maps the same file
// sees exactly the bytes a FeatureRef's (offset, length) names, including
// gathered spans -- an anonymous arena mirrored to a file could not offer
// that, because the gathers would live only in this process.
type Group struct {
	buf   []byte // the whole file
	path  string
	gen   uint64
	rows  int
	dims  int
	dtype exec.VecDType
	index map[uint64]uint32 // vid -> row

	mu      sync.Mutex
	scratch uint64 // next free byte of the gather region
	live    int    // spans handed out and not yet released
	// refs counts holders that may read the mapping (Acquire/Release);
	// Close unmaps only when it drops to zero, so a reader streaming rows
	// during a refresh never touches an unmapped page -- a fault there
	// is a SIGBUS, not a recoverable error.
	refs   int
	closed bool
}

func (g *Group) width() int { return g.dims * g.dtype.Width() }

// scratchStart is the first byte past the rows and index.
func (g *Group) scratchStart() uint64 { return uint64(groupHeaderLen + g.rows*g.width() + g.rows*8) }

func (g *Group) Path() string         { return g.path }
func (g *Group) Generation() uint64   { return g.gen }
func (g *Group) Dims() int            { return g.dims }
func (g *Group) DType() exec.VecDType { return g.dtype }
func (g *Group) Rows() int            { return g.rows }

// Bytes is a view of the mapping: what a FeatureRef's (offset, length)
// names. Valid until Close.
func (g *Group) Bytes(off, n uint64) []byte { return g.buf[off : off+n] }

// GroupPath is the file a group is sealed to: <dir>/<pid>-<name>-<gen>.arena.
func GroupPath(dir string, pid uint32, name string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%d-%s-%d.arena", pid, name, gen))
}

// minScratch is the smallest gather region a sealed group gets.
const minScratch = 4 << 20

// scratchLen sizes the gather region for dataLen bytes of rows. A Sample
// stream holds one span per hop until it ends, each over a distinct
// frontier, and the last also over its leaves: at most hops+1 copies of
// the rows, and on a small graph the frontiers really do approach the
// whole row set. Four copies hold a three-hop stream outright; the floor
// keeps a small group from being the limit while several streams are in
// flight. The file is sparse, so bytes never gathered into cost nothing.
func scratchLen(dataLen int) int { return max(4*dataLen, minScratch) }

// Build packs rows (which must all be dims×width bytes) into a new sealed
// group under dir. Rows are sorted by vid; a vid given twice is an error,
// since two rows for one vertex is a loader bug and not a tie to break.
func Build(dir string, pid uint32, name string, gen uint64, rows []Row, dtype exec.VecDType, dims int) (*Group, error) {
	return build(dir, pid, name, gen, rows, dtype, dims, -1)
}

// build is Build with the gather region's length chosen by the caller;
// scratch < 0 means scratchLen. Tests use it to fill a region.
func build(dir string, pid uint32, name string, gen uint64, rows []Row, dtype exec.VecDType, dims, scratch int) (*Group, error) {
	if dims <= 0 || dims > exec.MaxVectorDims {
		return nil, fmt.Errorf("features: %d dims is outside 1..%d", dims, exec.MaxVectorDims)
	}
	width := dims * dtype.Width()
	for _, r := range rows {
		if len(r.Data) != width {
			return nil, fmt.Errorf("features: vertex %d's row is %d bytes, want %d", r.VID, len(r.Data), width)
		}
	}
	sorted := make([]Row, len(rows))
	copy(sorted, rows)
	sortRows(sorted)
	for i := 1; i < len(sorted); i++ {
		if sorted[i].VID == sorted[i-1].VID {
			return nil, fmt.Errorf("features: vertex %d has two rows in group %q", sorted[i].VID, name)
		}
	}
	dataLen := len(sorted) * width
	indexLen := len(sorted) * 8
	if scratch < 0 {
		scratch = scratchLen(dataLen)
	}
	total := groupHeaderLen + dataLen + indexLen + scratch
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := GroupPath(dir, pid, name, gen)
	buf, err := mapFile(path, total, true)
	if err != nil {
		return nil, err
	}
	copy(buf[0:4], groupMagic)
	binary.LittleEndian.PutUint32(buf[4:8], groupVersion)
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(sorted)))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(dims))
	buf[16] = byte(dtype)
	binary.LittleEndian.PutUint64(buf[20:28], gen)
	index := make(map[uint64]uint32, len(sorted))
	data := buf[groupHeaderLen : groupHeaderLen+dataLen]
	idx := buf[groupHeaderLen+dataLen : groupHeaderLen+dataLen+indexLen]
	for i, r := range sorted {
		copy(data[i*width:], r.Data)
		binary.LittleEndian.PutUint64(idx[8*i:], r.VID)
		index[r.VID] = uint32(i)
	}
	g := &Group{buf: buf, path: path, gen: gen, rows: len(sorted), dims: dims, dtype: dtype, index: index}
	g.scratch = g.scratchStart()
	return g, nil
}

// Open maps a sealed group file (a restarted node, or a test standing in
// for the sidecar). The scratch region is whatever the file holds past
// the index, so a file written by Build gathers as before.
func Open(path string) (*Group, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if st.Size() < groupHeaderLen {
		return nil, errors.New("features: not a group file")
	}
	buf, err := mapFile(path, int(st.Size()), false)
	if err != nil {
		return nil, err
	}
	if string(buf[0:4]) != groupMagic || binary.LittleEndian.Uint32(buf[4:8]) != groupVersion {
		_ = unix.Munmap(buf)
		return nil, errors.New("features: not a group file")
	}
	rows := int(binary.LittleEndian.Uint32(buf[8:12]))
	dims := int(binary.LittleEndian.Uint32(buf[12:16]))
	dtype := exec.VecDType(buf[16])
	gen := binary.LittleEndian.Uint64(buf[20:28])
	width := dims * dtype.Width()
	dataLen, indexLen := rows*width, rows*8
	if dims <= 0 || len(buf) < groupHeaderLen+dataLen+indexLen {
		_ = unix.Munmap(buf)
		return nil, fmt.Errorf("features: group file is %d bytes, header implies at least %d",
			len(buf), groupHeaderLen+dataLen+indexLen)
	}
	index := make(map[uint64]uint32, rows)
	idx := buf[groupHeaderLen+dataLen:]
	for i := 0; i < rows; i++ {
		index[binary.LittleEndian.Uint64(idx[8*i:])] = uint32(i)
	}
	g := &Group{buf: buf, path: path, gen: gen, rows: rows, dims: dims, dtype: dtype, index: index}
	g.scratch = g.scratchStart()
	return g, nil
}

// mapFile maps path read-write and shared, creating it at size when
// create is set. A file-backed mapping can SIGBUS if the file is
// truncated underneath it, so nothing here ever truncates a live group;
// a previous generation is unlinked, never shrunk.
func mapFile(path string, size int, create bool) ([]byte, error) {
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if create {
		if err := f.Truncate(int64(size)); err != nil {
			return nil, err
		}
	}
	if size == 0 {
		return nil, errors.New("features: empty group file")
	}
	buf, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("features: map %s: %w", path, err)
	}
	return buf, nil
}

// Acquire takes a reference for a reader that will hold views past the
// call that got them; it fails once Close has been called. Every Acquire
// is paired with a Release.
func (g *Group) Acquire() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.refs++
	return true
}

// Release drops a reference, unmapping if Close is waiting on it.
func (g *Group) Release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refs--
	if g.refs == 0 && g.closed {
		_ = g.unmapLocked()
	}
}

// Row is a zero-copy view of one vertex's row.
func (g *Group) Row(vid uint64) ([]byte, bool) {
	r, ok := g.index[vid]
	if !ok {
		return nil, false
	}
	off := groupHeaderLen + int(r)*g.width()
	return g.buf[off : off+g.width()], true
}

// Has reports whether vid has a row.
func (g *Group) Has(vid uint64) bool { _, ok := g.index[vid]; return ok }

// Gather copies the rows of vids, in order, into one contiguous span of
// the scratch region and returns its offset and length; vids with no row
// are listed as missing and skipped. The span is valid until release.
//
// A bump allocator: spans are appended until the region is full, and the
// region rewinds when nothing is held. A gather that does not fit while
// spans are live gets ErrScratchFull rather than a span over someone
// else's bytes -- the region is sized (scratchLen) for a whole stream's
// spans and then some, so this bites only under many streams in flight,
// or a caller that leaks releases.
func (g *Group) Gather(vids []uint64) (offset, length uint64, missing []uint64, release func(), err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return 0, 0, nil, nil, errors.New("features: group is closed")
	}
	w := uint64(g.width())
	need := uint64(0)
	for _, v := range vids {
		if _, ok := g.index[v]; ok {
			need += w
		}
	}
	limit := uint64(len(g.buf))
	if g.scratch+need > limit {
		if g.live > 0 {
			return 0, 0, nil, nil, ErrScratchFull
		}
		g.scratch = g.scratchStart()
		if g.scratch+need > limit {
			return 0, 0, nil, nil, fmt.Errorf("features: gather of %d bytes exceeds the %d-byte scratch",
				need, limit-g.scratch)
		}
	}
	offset = g.scratch
	dst := g.buf[offset : offset+need]
	at := 0
	for _, v := range vids {
		r, ok := g.index[v]
		if !ok {
			missing = append(missing, v)
			continue
		}
		src := groupHeaderLen + int(r)*g.width()
		copy(dst[at:], g.buf[src:src+g.width()])
		at += g.width()
	}
	g.scratch += need
	g.live++
	var once sync.Once
	release = func() {
		once.Do(func() {
			g.mu.Lock()
			g.live--
			if g.live == 0 {
				g.scratch = g.scratchStart()
			}
			g.mu.Unlock()
		})
	}
	return offset, need, missing, release, nil
}

// Close marks the group closed and unmaps the file once no reference
// holds it. Views taken without a reference are invalid after.
func (g *Group) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	g.closed = true
	if g.refs > 0 {
		return nil
	}
	return g.unmapLocked()
}

func (g *Group) unmapLocked() error {
	if g.buf == nil {
		return nil
	}
	err := unix.Munmap(g.buf)
	g.buf = nil
	return err
}

// sortRows orders rows by vid. Rows from a prefix scan arrive in key
// order, which is vid order, so this is usually a no-op pass.
func sortRows(rows []Row) {
	slices.SortFunc(rows, func(a, b Row) int { return cmp.Compare(a.VID, b.VID) })
}

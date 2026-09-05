// Package arena provides off-heap, pointer-free memory regions backed by
// anonymous private mmap. Arena memory is invisible to the Go GC (it contains
// no Go pointers), which keeps GC mark-phase cost independent of graph size.
//
// Safety contract:
//   - All intra-arena references are uint32 offsets, never pointers.
//   - []T views obtained via Uint64s/Bytes alias the mapping: callers MUST
//     hold a Pin for the duration of use to prevent unmap-under-view.
//   - Seal before exposing an arena to concurrent readers; Alloc after Seal
//     fails (writers must be quiesced first).
package arena

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// DefaultSize is the default arena segment size (64 MiB).
	DefaultSize = 64 << 20
	align       = 8
)

var (
	ErrSealed   = errors.New("arena: sealed")
	ErrOverflow = errors.New("arena: out of space")
	ErrClosed   = errors.New("arena: closed")
)

// Arena is a single contiguous off-heap segment.
type Arena struct {
	name string
	buf  []byte // mmap-backed; len == capacity

	off    atomic.Uint64 // bump offset (bytes, 8-aligned)
	refs   atomic.Int32  // pin count; mapping torn down at zero after Close
	sealed atomic.Bool
	closed atomic.Bool

	allocCount atomic.Uint64
}

// New creates an anonymous private mapping of the given size (rounded up to
// the alignment). Anonymous mappings avoid the truncate-SIGSEGV hazard of
// file-backed mappings.
func New(name string, size int) (*Arena, error) {
	if size <= 0 {
		size = DefaultSize
	}
	size = (size + align - 1) / align * align
	buf, err := unix.Mmap(-1, 0, size,
		unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	if err != nil {
		return nil, fmt.Errorf("arena %q: mmap: %w", name, err)
	}
	a := &Arena{name: name, buf: buf}
	a.refs.Store(1) // owner reference
	return a, nil
}

// Alloc reserves n bytes and returns its offset. Safe for concurrent use.
// A failed Alloc does not consume space.
func (a *Arena) Alloc(n int) (uint32, error) {
	if a.closed.Load() {
		return 0, ErrClosed
	}
	if a.sealed.Load() {
		return 0, ErrSealed
	}
	if n <= 0 {
		n = 1
	}
	n = (n + align - 1) / align * align
	for {
		o := a.off.Load()
		if o+uint64(n) > uint64(len(a.buf)) {
			return 0, ErrOverflow
		}
		if a.off.CompareAndSwap(o, o+uint64(n)) {
			a.allocCount.Add(1)
			return uint32(o), nil
		}
	}
}

// Bytes returns a zero-copy view of n bytes at off, or nil if the view does
// not lie wholly inside the mapping. Caller must hold a Pin.
//
// The bounds arithmetic is done in int, not uint32: computing off+n in
// uint32 wraps for a large n and turns an out-of-range view into an
// in-range one.
func (a *Arena) Bytes(off uint32, n int) []byte {
	if n < 0 {
		return nil
	}
	lo := int(off)
	if lo > len(a.buf) || n > len(a.buf)-lo {
		return nil
	}
	if n == 0 {
		return nil
	}
	return a.buf[lo : lo+n : lo+n]
}

// Uint64s returns a zero-copy []uint64 view of n words at off, or nil if
// the view does not lie wholly inside the mapping.
// The slice header is the only Go pointer involved; it points into the
// mapping, so the caller MUST hold a Pin for the view's lifetime.
//
// n == 0 returns nil without touching the mapping: taking the address of
// buf[off] first panics when off is the arena's high-water mark, which is
// exactly where a zero-length run lands.
func (a *Arena) Uint64s(off uint32, n int) []uint64 {
	if !a.inBounds(off, n, 8) {
		return nil
	}
	p := (*uint64)(unsafe.Pointer(&a.buf[off]))
	return unsafe.Slice(p, n)
}

// Uint32s is the uint32 analogue of Uint64s.
func (a *Arena) Uint32s(off uint32, n int) []uint32 {
	if !a.inBounds(off, n, 4) {
		return nil
	}
	p := (*uint32)(unsafe.Pointer(&a.buf[off]))
	return unsafe.Slice(p, n)
}

// inBounds reports whether n elements of the given width at off lie wholly
// inside the mapping. n == 0 is always out of bounds for view purposes: the
// caller gets nil rather than a header pointing at the mapping's edge.
func (a *Arena) inBounds(off uint32, n, width int) bool {
	if n <= 0 {
		return false
	}
	lo := int(off)
	return lo <= len(a.buf) && n <= (len(a.buf)-lo)/width
}

func (a *Arena) checkBound(off uint32, width int) {
	if int(off) > len(a.buf) || width > len(a.buf)-int(off) {
		panic(fmt.Sprintf("arena %q: offset %d (width %d) out of bounds (cap %d)",
			a.name, off, width, len(a.buf)))
	}
}

// Uint64At reads one word at off, panicking on OOB rather than slicing past
// the mapping: a.buf[off:] on a short tail panics with a bare slice message
// that hides which arena and offset were at fault.
func (a *Arena) Uint64At(off uint32) uint64 {
	a.checkBound(off, 8)
	return binary.LittleEndian.Uint64(a.buf[off:])
}
func (a *Arena) PutUint64(off uint32, v uint64) {
	a.checkBound(off, 8)
	binary.LittleEndian.PutUint64(a.buf[off:], v)
}
func (a *Arena) Uint32At(off uint32) uint32 {
	a.checkBound(off, 4)
	return binary.LittleEndian.Uint32(a.buf[off:])
}
func (a *Arena) PutUint32(off uint32, v uint32) {
	a.checkBound(off, 4)
	binary.LittleEndian.PutUint32(a.buf[off:], v)
}
func (a *Arena) Float32At(off uint32) float32 {
	return math.Float32frombits(a.Uint32At(off))
}
func (a *Arena) PutFloat32(off uint32, f float32) { a.PutUint32(off, math.Float32bits(f)) }

// Pin prevents unmapping until Unpin, reporting whether the pin was taken.
// It fails once Close has been called: an unconditional increment can take
// the refcount 0 -> 1 after the mapping has already been torn down, and the
// next accessor then dereferences nil deep inside a reader instead of
// failing at the offending Pin.
func (a *Arena) Pin() bool {
	for {
		r := a.refs.Load()
		if r <= 0 || a.closed.Load() {
			return false
		}
		if a.refs.CompareAndSwap(r, r+1) {
			return true
		}
	}
}

// Unpin releases a Pin (or the owner reference during Close).
func (a *Arena) Unpin() {
	if r := a.refs.Add(-1); r < 0 {
		panic("arena: unbalanced Unpin")
	} else if r == 0 && a.closed.Load() {
		a.destroy()
	}
}

// Seal marks the arena immutable: subsequent Allocs fail with ErrSealed.
func (a *Arena) Seal() { a.sealed.Store(true) }

func (a *Arena) Used() int      { return int(a.off.Load()) }
func (a *Arena) Cap() int       { return len(a.buf) }
func (a *Arena) Name() string   { return a.name }
func (a *Arena) Allocs() uint64 { return a.allocCount.Load() }

// Madvise forwards an madvise hint (e.g. unix.MADV_RANDOM on adjacency
// arenas, MADV_WILLNEED after snapshot load).
func (a *Arena) Madvise(advice int) error { return unix.Madvise(a.buf, advice) }

// Close drops the owner reference; the mapping is torn down once the last
// Pin is released. Idempotent.
func (a *Arena) Close() error {
	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}
	a.Unpin()
	return nil
}

func (a *Arena) destroy() {
	_ = unix.Munmap(a.buf)
	a.buf = nil
}

// Pool hands out arenas, rolling over to a fresh segment when the current
// one fills. Retained segments stay addressable (offsets are stable within
// each segment) until Pool.Close.
type Pool struct {
	mu   sync.Mutex
	name string
	size int
	cur  *Arena
	all  []*Arena
}

func NewPool(name string, segSize int) *Pool {
	return &Pool{name: name, size: segSize}
}

// Alloc reserves n bytes, returning the owning segment and offset.
func (p *Pool) Alloc(n int) (*Arena, uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cur == nil {
		a, err := New(p.name, p.size)
		if err != nil {
			return nil, 0, err
		}
		p.cur = a
		p.all = append(p.all, a)
		p.size = a.Cap() // New may have substituted DefaultSize for size <= 0
	}
	off, err := p.cur.Alloc(n)
	if err == ErrOverflow {
		p.cur.Seal()
		a, aerr := New(p.name, max(p.size, n))
		if aerr != nil {
			return nil, 0, aerr
		}
		p.cur = a
		p.all = append(p.all, a)
		off, err = a.Alloc(n)
	}
	return p.cur, off, err
}

// Segments returns every segment allocated so far (oldest first).
func (p *Pool) Segments() []*Arena {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*Arena(nil), p.all...)
}

// Close closes all segments (each unmaps once its pins drain).
func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range p.all {
		_ = a.Close()
	}
	p.all = nil
	p.cur = nil
	return nil
}

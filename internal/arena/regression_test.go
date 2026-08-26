package arena

import "testing"

// D4: a zero-length view must not touch the mapping. Uint64s took the
// address of buf[off] before consulting n, so a zero-length view at the
// arena's high-water mark indexed one past the end.
func TestZeroLengthViewAtHighWaterMark(t *testing.T) {
	a, err := New("t", 8)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	off, err := a.Alloc(8)
	if err != nil {
		t.Fatal(err)
	}
	end := off + 8
	if got := a.Uint64s(end, 0); len(got) != 0 {
		t.Errorf("Uint64s(end, 0) = %v, want empty", got)
	}
	if got := a.Uint32s(end, 0); len(got) != 0 {
		t.Errorf("Uint32s(end, 0) = %v, want empty", got)
	}
	if got := a.Bytes(end, 0); len(got) != 0 {
		t.Errorf("Bytes(end, 0) = %v, want empty", got)
	}
}

// D4: Bytes computed off+n in uint32, so a large n wrapped instead of
// reporting an out-of-range view.
func TestBytesRejectsOutOfRangeView(t *testing.T) {
	a, err := New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	for _, tc := range []struct {
		name string
		off  uint32
		n    int
	}{
		{"past end", 0, 65},
		{"wrapping length", 16, 1 << 30},
		{"offset past end", 128, 1},
		{"negative length", 0, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panicked instead of returning nil: %v", r)
				}
			}()
			if got := a.Bytes(tc.off, tc.n); got != nil {
				t.Errorf("Bytes(%d, %d) = %d bytes, want nil", tc.off, tc.n, len(got))
			}
		})
	}
}

// D9: once Close has dropped the owner reference and the last pin has
// drained, the mapping is gone. A late Pin must be refused, not take the
// refcount 0 -> 1 with no mapping behind it.
func TestPinAfterDestroyIsRefused(t *testing.T) {
	a, err := New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if a.Pin() {
		t.Fatal("Pin succeeded on a destroyed arena")
	}
}

// A pin taken before Close keeps the mapping alive, and Close defers the
// unmap until it drains.
func TestPinDefersUnmap(t *testing.T) {
	a, err := New("t", 64)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Pin() {
		t.Fatal("Pin failed on a live arena")
	}
	off, err := a.Alloc(8)
	if err != nil {
		t.Fatal(err)
	}
	a.PutUint64(off, 42)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	// Still mapped: the reader's pin outlives the owner reference.
	if got := a.Uint64At(off); got != 42 {
		t.Fatalf("value after Close with a live pin = %d, want 42", got)
	}
	a.Unpin()
	if a.Pin() {
		t.Fatal("Pin succeeded after the last pin drained")
	}
}

// D11: a Pool built with segSize 0 must use the same segment size for the
// first segment and every rollover, rather than a 64 MiB segment followed
// by n-byte ones.
func TestPoolRolloverSegmentSizeIsStable(t *testing.T) {
	p := NewPool("t", 0)
	defer func() { _ = p.Close() }()
	first, _, err := p.Alloc(16)
	if err != nil {
		t.Fatal(err)
	}
	// Fill the first segment so the next Alloc rolls over.
	for {
		_, _, err := p.Alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Segments()) > 1 {
			break
		}
	}
	segs := p.Segments()
	if got, want := segs[1].Cap(), first.Cap(); got != want {
		t.Errorf("rollover segment cap = %d, want %d (same as the first)", got, want)
	}
}

// An allocation larger than the segment size still succeeds, in a segment
// sized to fit it.
func TestPoolAllocLargerThanSegment(t *testing.T) {
	p := NewPool("t", 1<<12)
	defer func() { _ = p.Close() }()
	a, off, err := p.Alloc(1 << 16)
	if err != nil {
		t.Fatal(err)
	}
	if a.Cap() < 1<<16 {
		t.Errorf("segment cap = %d, want >= %d", a.Cap(), 1<<16)
	}
	if got := a.Bytes(off, 1<<16); len(got) != 1<<16 {
		t.Errorf("view = %d bytes, want %d", len(got), 1<<16)
	}
}

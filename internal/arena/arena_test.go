package arena

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestAllocAndViews(t *testing.T) {
	a, err := New("t", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	off, err := a.Alloc(16)
	if err != nil {
		t.Fatal(err)
	}
	a.PutUint64(off, 0xdeadbeefcafebabe)
	a.PutUint64(off+8, 42)
	if got := a.Uint64At(off); got != 0xdeadbeefcafebabe {
		t.Fatalf("Uint64At = %#x", got)
	}
	if got := a.Uint64At(off + 8); got != 42 {
		t.Fatalf("Uint64At(+8) = %d", got)
	}

	wOff, err := a.Alloc(8 * 4)
	if err != nil {
		t.Fatal(err)
	}
	words := a.Uint64s(wOff, 4)
	for i := range words {
		words[i] = uint64(i * i)
	}
	for i := range words {
		if a.Uint64At(wOff+uint32(i*8)) != uint64(i*i) {
			t.Fatalf("view mismatch at %d", i)
		}
	}
	if a.Used() < 24 {
		t.Fatalf("Used = %d", a.Used())
	}
	if err := a.Madvise(unix.MADV_RANDOM); err != nil {
		t.Fatalf("madvise: %v", err)
	}
}

func TestOverflow(t *testing.T) {
	a, _ := New("t", 64)
	defer func() { _ = a.Close() }()
	if _, err := a.Alloc(48); err != nil {
		t.Fatalf("first alloc: %v", err)
	}
	if _, err := a.Alloc(48); err != ErrOverflow {
		t.Fatalf("expected ErrOverflow, got %v", err)
	}
}

func TestSeal(t *testing.T) {
	a, _ := New("t", 1024)
	defer func() { _ = a.Close() }()
	a.Seal()
	if _, err := a.Alloc(8); err != ErrSealed {
		t.Fatalf("expected ErrSealed, got %v", err)
	}
}

func TestUnbalancedUnpinPanics(t *testing.T) {
	a, _ := New("t", 1024)
	// No Close: the mapping intentionally leaks in the test process; the
	// point of the test is the panic on the second Unpin.
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic on unbalanced Unpin")
		}
	}()
	a.Unpin() // refs 1 -> 0, not closed: no destroy, no panic
	a.Unpin() // refs -> -1: panic
}

func TestPoolRollover(t *testing.T) {
	p := NewPool("p", 128)
	defer func() { _ = p.Close() }()
	type ref struct {
		a   *Arena
		off uint32
	}
	var refs []ref
	for i := 0; i < 5; i++ {
		a, off, err := p.Alloc(64)
		if err != nil {
			t.Fatal(err)
		}
		a.PutUint64(off, uint64(1000+i))
		refs = append(refs, ref{a, off})
	}
	if len(p.Segments()) < 3 {
		t.Fatalf("expected >=3 segments, got %d", len(p.Segments()))
	}
	for i, r := range refs {
		if got := r.a.Uint64At(r.off); got != uint64(1000+i) {
			t.Fatalf("ref %d: got %d", i, got)
		}
	}
}

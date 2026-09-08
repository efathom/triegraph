package exec

import (
	"errors"
	"testing"

	"triegraph/internal/index"
)

// failingCursor is a SliceCursor that reports a failure, so the "exhausted
// versus failed" distinction can be exercised.
type failingCursor struct {
	index.Cursor
	err    error
	closes int
}

func (f *failingCursor) Err() error { return f.err }
func (f *failingCursor) Close()     { f.closes++; f.Cursor.Close() }

// Every vertex is bound, including the FIRST. A fresh cursor is already
// positioned at its first element, so an operator that advanced before
// reading would silently drop it.
func TestLabelScanBindsEveryVertexIncludingTheFirst(t *testing.T) {
	op := NewLabelScan("n", index.NewSliceCursor([]uint64{2, 5, 9}))
	defer op.Close()

	var got []uint64
	for op.Next() {
		v, ok := op.Row()["n"].AsVID()
		if !ok {
			t.Fatalf("row %v does not bind a vid", op.Row())
		}
		got = append(got, v)
	}
	if err := op.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 2 || got[1] != 5 || got[2] != 9 {
		t.Fatalf("bound %v, want [2 5 9] — a missing 2 means the operator advanced before reading", got)
	}
}

// An empty label yields no rows and no error.
func TestLabelScanOnAnEmptyLabel(t *testing.T) {
	op := NewLabelScan("n", index.NewSliceCursor(nil))
	defer op.Close()
	if op.Next() {
		t.Errorf("an empty cursor produced a row: %v", op.Row())
	}
	if err := op.Err(); err != nil {
		t.Errorf("Err = %v, want nil", err)
	}
}

// A cursor failure surfaces through Err rather than reading as exhaustion.
// Without this a storage error returns a smaller answer with no error
// anywhere, which is the failure the index.Cursor contract warns about.
func TestLabelScanReportsACursorFailure(t *testing.T) {
	boom := errors.New("badger: read failed")
	cur := &failingCursor{Cursor: index.NewSliceCursor([]uint64{1}), err: boom}
	op := NewLabelScan("n", cur)
	defer op.Close()
	for op.Next() {
	}
	if !errors.Is(op.Err(), boom) {
		t.Errorf("Err = %v, want the cursor's failure", op.Err())
	}
}

// Close is idempotent and closes the cursor exactly once.
func TestLabelScanCloseIsIdempotent(t *testing.T) {
	cur := &failingCursor{Cursor: index.NewSliceCursor([]uint64{1})}
	op := NewLabelScan("n", cur)
	op.Next()
	op.Close()
	op.Close()
	if cur.closes != 1 {
		t.Errorf("cursor closed %d times, want 1", cur.closes)
	}
}

// advanceCountingCursor records how many times it was advanced.
type advanceCountingCursor struct {
	index.Cursor
	advances int
}

func (c *advanceCountingCursor) Next() bool { c.advances++; return c.Cursor.Next() }

// The operator PULLS. Taking one row must advance the cursor once, not drain
// it — that is the whole difference from VertexScan, which is handed a slice
// somebody already materialised.
//
// Without this the change would compile identically and allocate just as
// much: a "streaming" operator that drained its cursor into a buffer on
// first Next would pass every other test here.
func TestLabelScanIsLazy(t *testing.T) {
	cur := &advanceCountingCursor{Cursor: index.NewSliceCursor([]uint64{1, 2, 3, 4, 5, 6, 7, 8})}
	op := NewLabelScan("n", cur)
	defer op.Close()

	if !op.Next() {
		t.Fatal("no first row")
	}
	if cur.advances != 0 {
		t.Errorf("the first row advanced the cursor %d times; a fresh cursor is already "+
			"positioned at its first element", cur.advances)
	}
	if !op.Next() {
		t.Fatal("no second row")
	}
	if cur.advances != 1 {
		t.Errorf("two rows cost %d advances, want 1 — the operator is draining, not pulling",
			cur.advances)
	}
}

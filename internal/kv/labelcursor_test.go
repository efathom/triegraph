package kv

import (
	"testing"

	"triegraph/internal/index"
)

// seedLabels writes vids under label in one transaction.
func seedLabels(t *testing.T, st *Store, pid uint32, label uint16, vids ...uint64) {
	t.Helper()
	if err := st.Update(func(x *Txn) error {
		for _, v := range vids {
			if err := x.CreateVertex(pid, v, []uint16{label}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// The cursor yields a label's vids ascending, and agrees exactly with the
// materialising LabelVertices it replaces on the query path.
func TestLabelCursorMatchesLabelVertices(t *testing.T) {
	st := openTestStore(t)
	const pid, label = uint32(1), uint16(7)
	seedLabels(t, st, pid, label, 9, 2, 5, 40, 11)
	// A second label, to prove the cursor stops at its own prefix rather
	// than running on into the next one.
	seedLabels(t, st, pid, 8, 3, 77)

	if err := st.ViewAt(0, func(x *Txn) error {
		want, err := x.LabelVertices(pid, label)
		if err != nil {
			return err
		}

		c := x.LabelCursor(pid, label)
		defer c.Close()
		var got []uint64
		for !c.AtEnd() {
			got = append(got, c.Key())
			c.Next()
		}
		// MUST check: an exhausted and a failed cursor are indistinguishable
		// from AtEnd alone.
		if err := c.Err(); err != nil {
			return err
		}

		if len(got) != len(want) {
			t.Fatalf("cursor yielded %v, LabelVertices %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("cursor yielded %v, LabelVertices %v", got, want)
			}
		}
		// Ascending, which is what makes it a Cursor rather than a bag: the
		// LTJ layer and Seek both depend on the order.
		for i := 1; i < len(got); i++ {
			if got[i-1] >= got[i] {
				t.Fatalf("not ascending: %v", got)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A label with no vertices is an empty cursor, not an error and not a nil.
func TestLabelCursorOnAnEmptyLabel(t *testing.T) {
	st := openTestStore(t)
	if err := st.ViewAt(0, func(x *Txn) error {
		c := x.LabelCursor(1, 99)
		defer c.Close()
		if !c.AtEnd() {
			t.Errorf("a label with no vertices yielded %d", c.Key())
		}
		return c.Err()
	}); err != nil {
		t.Fatal(err)
	}
}

// Seek positions at the first vid >= target, which is the half of the
// Cursor contract a scan does not exercise but LTJ does.
func TestLabelCursorSeek(t *testing.T) {
	st := openTestStore(t)
	const pid, label = uint32(1), uint16(7)
	seedLabels(t, st, pid, label, 2, 5, 9, 40)

	if err := st.ViewAt(0, func(x *Txn) error {
		for _, c := range []struct {
			target uint64
			want   uint64
			end    bool
		}{
			{0, 2, false},
			{5, 5, false},
			{6, 9, false},
			{40, 40, false},
			{41, 0, true},
		} {
			cur := x.LabelCursor(pid, label)
			cur.Seek(c.target)
			if c.end {
				if !cur.AtEnd() {
					t.Errorf("Seek(%d) landed on %d, want the end", c.target, cur.Key())
				}
			} else if cur.AtEnd() {
				t.Errorf("Seek(%d) hit the end, want %d", c.target, c.want)
			} else if cur.Key() != c.want {
				t.Errorf("Seek(%d) = %d, want %d", c.target, cur.Key(), c.want)
			}
			if err := cur.Err(); err != nil {
				cur.Close()
				return err
			}
			cur.Close()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Close is idempotent, matching AdjCursor: an evicting or double-deferring
// caller must not have to track whether it already closed.
func TestLabelCursorCloseIsIdempotent(t *testing.T) {
	st := openTestStore(t)
	seedLabels(t, st, 1, 7, 3)
	if err := st.ViewAt(0, func(x *Txn) error {
		c := x.LabelCursor(1, 7)
		c.Close()
		c.Close()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

var _ index.Cursor = (*LabelCursor)(nil)

package kv

import (
	"testing"

	"triegraph/internal/index"
)

func TestAdjCursorEndToEnd(t *testing.T) {
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	const pid, src, etype = 1, 100, 0
	edges := []uint64{2, 5, 9, 40}
	err = s.Update(func(tx *Txn) error {
		for i, dst := range edges {
			if err := tx.SetEdgeLocal(pid, src, etype, dst, uint64(i+1), nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	c, err := s.NewAdjCursor(0, pid, src, etype)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var got []uint64
	for !c.AtEnd() {
		got = append(got, c.Key())
		c.Next()
	}
	if len(got) != 4 || got[0] != 2 || got[1] != 5 || got[2] != 9 || got[3] != 40 {
		t.Fatalf("iteration: got %v", got)
	}

	c2, err := s.NewAdjCursor(0, pid, src, etype)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	c2.Seek(5)
	if c2.AtEnd() || c2.Key() != 5 {
		t.Fatalf("seek 5: got %v", c2)
	}
	c2.Seek(6)
	if c2.AtEnd() || c2.Key() != 9 {
		t.Fatalf("seek 6: got key %d", c2.Key())
	}
	c2.Seek(41)
	if !c2.AtEnd() {
		t.Fatalf("seek 41: expected AtEnd, got %d", c2.Key())
	}
}

// Err starts nil on a healthy scan and sticks once the scan fails: reading
// past the end records the failure instead of panicking inside Badger, so an
// operator checking Err can tell "no more neighbours" from "scan broke".
func TestAdjCursorErrIsSticky(t *testing.T) {
	s, _ := Open(Options{InMemory: true})
	defer func() { _ = s.Close() }()

	c, err := s.NewAdjCursor(0, 1, 99, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.AtEnd() {
		t.Fatal("cursor over an empty adjacency is not AtEnd")
	}
	if err := c.Err(); err != nil {
		t.Fatalf("fresh cursor Err = %v, want nil", err)
	}
	// Reading past the end is what used to panic on a nil Badger item.
	if got := c.Key(); got != 0 {
		t.Fatalf("Key past the end = %d, want 0", got)
	}
	if err := c.Err(); err == nil {
		t.Fatal("Key past the end left Err nil, want the sticky failure")
	}
	first := c.Err()
	c.Seek(5) // no-ops once failed; the original error is what matters
	if c.Err() != first {
		t.Fatal("Seek after failure replaced the sticky error")
	}
}

// LTJ intersection across two Badger-backed adjacency cursors (Tier-2 path).
func TestAdjCursorLTJIntersect(t *testing.T) {
	s, _ := Open(Options{InMemory: true})
	defer func() { _ = s.Close() }()

	err := s.Update(func(tx *Txn) error {
		for i, d := range []uint64{1, 3, 7, 8, 20} {
			if err := tx.SetEdgeLocal(1, 10, 0, d, uint64(i), nil); err != nil {
				return err
			}
		}
		for i, d := range []uint64{3, 8, 9, 20, 30} {
			if err := tx.SetEdgeLocal(1, 20, 0, d, uint64(i), nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ca, err := s.NewAdjCursor(0, 1, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer ca.Close()
	cb, err := s.NewAdjCursor(0, 1, 20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cb.Close()

	got := index.Collect([]index.Cursor{ca, cb})
	if len(got) != 3 || got[0] != 3 || got[1] != 8 || got[2] != 20 {
		t.Fatalf("intersection: got %v, want [3 8 20]", got)
	}
}

package kv

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"testing"
)

// mapOverlay is the simplest Overlay: a map of buffered ops.
type mapOverlay map[string]Op

func (m mapOverlay) Get(key []byte) ([]byte, bool, bool) {
	op, ok := m[string(key)]
	if !ok {
		return nil, false, false
	}
	return op.Val, op.Delete, true
}

func (m mapOverlay) Range(prefix []byte) []Op {
	var out []Op
	for _, op := range m {
		if bytes.HasPrefix(op.Key, prefix) {
			out = append(out, op)
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func (m mapOverlay) put(k, v []byte) { m[string(k)] = Op{Key: k, Val: v} }
func (m mapOverlay) del(k []byte)    { m[string(k)] = Op{Key: k, Delete: true} }

func overlayStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Update(func(x *Txn) error {
		for _, vid := range []uint64{1, 3, 5} {
			if err := x.Set(LabelIndexKey(1, 7, vid), nil); err != nil {
				return err
			}
			if err := x.Set(VertexStubKey(1, vid), nil); err != nil {
				return err
			}
		}
		if err := x.Set(VertexPropKey(1, 1, 2), []byte("old")); err != nil {
			return err
		}
		for _, dst := range []uint64{10, 30} {
			if err := x.SetEdgeLocal(1, 1, 4, dst, 0, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

// A transaction's buffer is part of what it reads: buffered puts appear,
// buffered deletes hide the stored row, through point reads, scans and
// every cursor.
func TestAnOverlayMergesIntoEveryReadPath(t *testing.T) {
	s := overlayStore(t)
	ov := mapOverlay{}
	ov.put(LabelIndexKey(1, 7, 4), nil) // new vertex 4 with label 7
	ov.del(LabelIndexKey(1, 7, 3))      // vertex 3 loses label 7
	ov.put(VertexPropKey(1, 1, 2), []byte("new"))
	ov.put(VertexPropKey(1, 1, 3), []byte("added"))
	ov.put(AdjOutKey(1, 1, 4, 20, 0), nil) // a new edge 1->20
	ov.del(AdjOutKey(1, 1, 4, 30, 0))      // edge 1->30 deleted
	ov.put(AdjInKey(1, 10, 4, 9, 0), nil)  // an in-edge 9->10

	x, err := s.NewReadTxn(0)
	if err != nil {
		t.Fatal(err)
	}
	defer x.Discard()
	x.SetOverlay(ov)

	if v, err := x.Get(VertexPropKey(1, 1, 2)); err != nil || string(v) != "new" {
		t.Fatalf("Get overwritten = %q, %v", v, err)
	}
	if _, err := x.Get(LabelIndexKey(1, 7, 3)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get deleted: err = %v, want ErrNotFound", err)
	}

	var vals []string
	if err := x.ScanPrefix(vertexPropPrefix(1, 1), func(_, v []byte) error {
		vals = append(vals, string(v))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(vals) != 2 || vals[0] != "new" || vals[1] != "added" {
		t.Fatalf("ScanPrefix = %v, want [new added]", vals)
	}

	var labelled []uint64
	c := x.LabelCursor(1, 7)
	for ; !c.AtEnd(); c.Next() {
		labelled = append(labelled, c.Key())
	}
	c.Close()
	if want := []uint64{1, 4, 5}; !equalU64(labelled, want) {
		t.Fatalf("LabelCursor = %v, want %v", labelled, want)
	}
	c = x.LabelCursor(1, 7)
	c.Seek(2)
	if c.AtEnd() || c.Key() != 4 {
		t.Fatalf("LabelCursor.Seek(2) landed on %d, want 4", c.Key())
	}
	c.Close()

	out := x.AdjCursor(1, 1, 4, false)
	var dsts []uint64
	for ; !out.AtEnd(); out.Next() {
		dsts = append(dsts, out.Key())
	}
	out.Close()
	if want := []uint64{10, 20}; !equalU64(dsts, want) {
		t.Fatalf("out cursor = %v, want %v", dsts, want)
	}
	in := x.AdjCursor(1, 10, 4, true)
	var srcs []uint64
	for ; !in.AtEnd(); in.Next() {
		srcs = append(srcs, in.Key())
	}
	in.Close()
	if want := []uint64{1, 9}; !equalU64(srcs, want) {
		t.Fatalf("in cursor = %v, want %v", srcs, want)
	}
}

func equalU64(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// CommitTxn: first committer wins on written and read keys, counters add
// up as deltas, and a commit lands where a later snapshot reads it.
func TestCommitTxnIsFirstCommitterWins(t *testing.T) {
	for _, managed := range []bool{true, false} {
		t.Run(fmt.Sprintf("managed=%v", managed), func(t *testing.T) { commitTxnFirstCommitterWins(t, managed) })
	}
}

func commitTxnFirstCommitterWins(t *testing.T, managed bool) {
	{
		s, err := Open(Options{InMemory: true, Managed: managed})
		if err != nil {
			t.Fatal(err)
		}
		k := VertexPropKey(1, 1, 1)
		ctr := LabelCardinalityKey(1, 1)

		x1, ts1, err := s.BeginTxn()
		if err != nil {
			t.Fatal(err)
		}
		x2, ts2, err := s.BeginTxn()
		if err != nil {
			t.Fatal(err)
		}
		x1.Discard()
		x2.Discard()
		if _, err := s.CommitTxn(ts1, []Op{{Key: k, Val: []byte("a")}}, nil, nil, map[string]int64{string(ctr): 2}); err != nil {
			t.Fatalf("managed=%v: first commit: %v", managed, err)
		}
		_, err = s.CommitTxn(ts2, []Op{{Key: k, Val: []byte("b")}}, nil, nil, map[string]int64{string(ctr): 5})
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("managed=%v: second commit err = %v, want ErrConflict", managed, err)
		}

		// A read of the key a later commit wrote conflicts too.
		x3, ts3, err := s.BeginTxn()
		if err != nil {
			t.Fatal(err)
		}
		x3.Discard()
		if _, err := s.CommitTxn(ts3, []Op{{Key: k, Val: []byte("c")}}, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		_, err = s.CommitTxn(ts3, []Op{{Key: VertexPropKey(1, 2, 1), Val: []byte("d")}}, [][]byte{k}, nil, nil)
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("managed=%v: read-set commit err = %v, want ErrConflict", managed, err)
		}

		x4, _, err := s.BeginTxn()
		if err != nil {
			t.Fatal(err)
		}
		if v, err := x4.Get(k); err != nil || string(v) != "c" {
			t.Fatalf("managed=%v: later snapshot reads %q, %v; want c", managed, v, err)
		}
		if n, err := x4.counter(ctr); err != nil || n != 2 {
			t.Fatalf("managed=%v: counter = %d, %v; want 2", managed, n, err)
		}
		x4.Discard()
		_ = s.Close()
	}
}

// A vertex read validates every row the vertex owns: anything of it
// written after the start fails the commit, a new label row included;
// another vertex's rows do not.
func TestCommitTxnValidatesAVertexRead(t *testing.T) {
	for _, managed := range []bool{true, false} {
		t.Run(fmt.Sprintf("managed=%v", managed), func(t *testing.T) {
			s, err := Open(Options{InMemory: true, Managed: managed})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			v := VertexRead{PID: 1, VID: 7}
			for name, c := range map[string]struct {
				ops      []Op
				counters map[string]int64
				conflict bool
			}{
				"in-edge":         {ops: []Op{{Key: AdjInKey(1, 7, 2, 9, 1)}}, conflict: true},
				"out-edge":        {ops: []Op{{Key: AdjOutKey(1, 7, 2, 9, 1)}}, conflict: true},
				"prop":            {ops: []Op{{Key: VertexPropKey(1, 7, 3), Val: []byte{0}}}, conflict: true},
				"new label":       {ops: []Op{{Key: LabelIndexKey(1, 44, 7)}}, counters: map[string]int64{string(LabelCardinalityKey(1, 44)): 1}, conflict: true},
				"another vertex":  {ops: []Op{{Key: VertexPropKey(1, 8, 3), Val: []byte{0}}, {Key: LabelIndexKey(1, 44, 8)}}},
				"another's edges": {ops: []Op{{Key: AdjOutKey(1, 8, 2, 9, 1)}}},
			} {
				x, ts, err := s.BeginTxn()
				if err != nil {
					t.Fatal(err)
				}
				x.Discard()
				if _, err := s.CommitTxn(ts, c.ops, nil, nil, c.counters); err != nil {
					t.Fatalf("%s: setup commit: %v", name, err)
				}
				_, err = s.CommitTxn(ts, []Op{{Key: VertexStubKey(1, 7), Delete: true}}, nil, []VertexRead{v}, nil)
				if got := errors.Is(err, ErrConflict); got != c.conflict {
					t.Fatalf("%s: err = %v, want conflict=%v", name, err, c.conflict)
				}
			}
		})
	}
}

// A labels-only vertex read validates the vertex's label rows, a label
// no vertex had at the start included, and nothing else of it.
func TestCommitTxnValidatesALabelsOnlyVertexRead(t *testing.T) {
	for _, managed := range []bool{true, false} {
		t.Run(fmt.Sprintf("managed=%v", managed), func(t *testing.T) {
			s, err := Open(Options{InMemory: true, Managed: managed})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			v := VertexRead{PID: 1, VID: 7, LabelsOnly: true}
			for name, c := range map[string]struct {
				ops      []Op
				counters map[string]int64
				conflict bool
			}{
				"new label":      {ops: []Op{{Key: LabelIndexKey(1, 45, 7)}}, counters: map[string]int64{string(LabelCardinalityKey(1, 45)): 1}, conflict: true},
				"prop":           {ops: []Op{{Key: VertexPropKey(1, 7, 3), Val: []byte{0}}}},
				"edge":           {ops: []Op{{Key: AdjOutKey(1, 7, 2, 9, 1)}}},
				"another vertex": {ops: []Op{{Key: LabelIndexKey(1, 45, 8)}}, counters: map[string]int64{string(LabelCardinalityKey(1, 45)): 1}},
			} {
				x, ts, err := s.BeginTxn()
				if err != nil {
					t.Fatal(err)
				}
				x.Discard()
				if _, err := s.CommitTxn(ts, c.ops, nil, nil, c.counters); err != nil {
					t.Fatalf("%s: setup commit: %v", name, err)
				}
				_, err = s.CommitTxn(ts, []Op{{Key: VertexPropKey(1, 7, 9), Val: []byte{0}}}, nil, []VertexRead{v}, nil)
				if got := errors.Is(err, ErrConflict); got != c.conflict {
					t.Fatalf("%s: err = %v, want conflict=%v", name, err, c.conflict)
				}
			}
		})
	}
}

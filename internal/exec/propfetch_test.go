package exec

import (
	"errors"
	"testing"
)

// recordingPrefetcher records the batches it was asked to warm.
type recordingPrefetcher struct {
	seen [][]uint64
	err  error
}

func (r *recordingPrefetcher) Fetch(vids []uint64) error {
	if r.err != nil {
		return r.err
	}
	r.seen = append(r.seen, append([]uint64(nil), vids...))
	return nil
}

func rowsOf(vids ...uint64) Operator {
	return NewVertexScan("a", vids)
}

// FIRST property: the operator is invisible. Rows out are rows in, same
// order and same count — it is a side effect on a cache, and any change it
// makes to the stream is a bug.
func TestPropertyFetchPassesRowsThroughUnchanged(t *testing.T) {
	want := []uint64{5, 3, 9, 3}
	op := NewPropertyFetch(rowsOf(want...), &recordingPrefetcher{}, []string{"a"})
	defer op.Close()

	var got []uint64
	for op.Next() {
		v, ok := op.Row()["a"].AsVID()
		if !ok {
			t.Fatalf("row lost its binding: %v", op.Row())
		}
		got = append(got, v)
	}
	if err := op.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("emitted %d rows for %d input rows", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d = %d, want %d; the operator reordered its input", i, got[i], want[i])
		}
	}
}

// The point of the operator: one warm-up per block, with each distinct
// vertex named once.
func TestPropertyFetchWarmsOncePerBlock(t *testing.T) {
	rp := &recordingPrefetcher{}
	op := NewPropertyFetch(rowsOf(1, 2, 3, 1, 2), rp, []string{"a"})
	drainRows(t, op)

	if len(rp.seen) != 1 {
		t.Fatalf("%d prefetches for one block, want 1", len(rp.seen))
	}
	if len(rp.seen[0]) != 3 {
		t.Errorf("warmed %v; a vertex bound by several rows must be named once", rp.seen[0])
	}
}

// A long input becomes several blocks, not one unbounded request.
func TestPropertyFetchSplitsALongInput(t *testing.T) {
	var vids []uint64
	for i := uint64(1); i <= 1200; i++ {
		vids = append(vids, i)
	}
	rp := &recordingPrefetcher{}
	op := NewPropertyFetch(rowsOf(vids...), rp, []string{"a"})
	op.batchRows = 512
	if n := len(drainRows(t, op)); n != 1200 {
		t.Fatalf("emitted %d rows, want 1200", n)
	}
	if len(rp.seen) != 3 { // 512 + 512 + 176
		t.Errorf("%d prefetches for 1200 rows at 512 per block, want 3", len(rp.seen))
	}
}

// Every named variable is warmed, not just the first.
func TestPropertyFetchWarmsEveryVariable(t *testing.T) {
	rp := &recordingPrefetcher{}
	child := &twoVarRows{rows: []Row{
		{"a": VID(1), "b": VID(100)},
		{"a": VID(2), "b": VID(200)},
	}}
	op := NewPropertyFetch(child, rp, []string{"a", "b"})
	drainRows(t, op)

	if len(rp.seen) != 1 {
		t.Fatalf("%d prefetches, want 1", len(rp.seen))
	}
	got := map[uint64]bool{}
	for _, v := range rp.seen[0] {
		got[v] = true
	}
	for _, want := range []uint64{1, 2, 100, 200} {
		if !got[want] {
			t.Errorf("vertex %d bound to a named variable was not warmed: %v", want, rp.seen[0])
		}
	}
}

// A binding that is not a vertex is skipped, not an error. A variable can
// hold a projected string by the time this operator sees it, and refusing
// would break a legal query.
func TestPropertyFetchSkipsNonVertexBindings(t *testing.T) {
	rp := &recordingPrefetcher{}
	child := &twoVarRows{rows: []Row{{"a": Str("not a vertex"), "b": VID(9)}}}
	op := NewPropertyFetch(child, rp, []string{"a", "b"})
	if n := len(drainRows(t, op)); n != 1 {
		t.Fatalf("emitted %d rows, want 1", n)
	}
	if err := op.Err(); err != nil {
		t.Fatalf("a non-vertex binding was treated as an error: %v", err)
	}
	if len(rp.seen) != 1 || len(rp.seen[0]) != 1 || rp.seen[0][0] != 9 {
		t.Errorf("warmed %v, want just the vertex binding [9]", rp.seen)
	}
}

// A prefetch failure must stop the query. The lookups it was warming are
// about to happen anyway; letting the block through with a cold cache turns
// one clear error into a stampede that each fail the same way.
func TestPropertyFetchReportsAFailedPrefetch(t *testing.T) {
	rp := &recordingPrefetcher{err: errors.New("partition unreachable")}
	op := NewPropertyFetch(rowsOf(1, 2), rp, []string{"a"})
	defer op.Close()

	if op.Next() {
		t.Error("a failed prefetch still emitted a row")
	}
	if op.Err() == nil {
		t.Fatal("a failed prefetch exhausted cleanly")
	}
}

// The child's error reaches the top.
func TestPropertyFetchForwardsAChildError(t *testing.T) {
	child := &twoVarRows{err: errors.New("child failed")}
	op := NewPropertyFetch(child, &recordingPrefetcher{}, []string{"a"})
	defer op.Close()
	if op.Next() {
		t.Error("a failed child still produced a row")
	}
	if op.Err() == nil {
		t.Fatal("the child's error did not reach Err")
	}
}

// twoVarRows is an operator over fixed rows, for the multi-variable cases
// VertexScan cannot express.
type twoVarRows struct {
	rows []Row
	pos  int
	err  error
}

func (o *twoVarRows) Next() bool {
	if o.err != nil || o.pos >= len(o.rows) {
		return false
	}
	o.pos++
	return true
}
func (o *twoVarRows) Row() Row   { return o.rows[o.pos-1] }
func (o *twoVarRows) Err() error { return o.err }
func (o *twoVarRows) Close()     {}

func drainRows(t *testing.T, op Operator) []Row {
	t.Helper()
	defer op.Close()
	var out []Row
	for op.Next() {
		out = append(out, op.Row())
	}
	if err := op.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

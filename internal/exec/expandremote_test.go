package exec

import (
	"context"
	"errors"
	"testing"
)

// countingExpander answers from a map and records how many round trips it
// was asked to make. The count is the whole point of this operator.
type countingExpander struct {
	adj   map[uint64][]uint64
	calls int
	seen  [][]uint64
	err   error
}

func (c *countingExpander) ExpandBatch(ctx context.Context, vids []uint64, out bool) (map[uint64][]uint64, error) {
	c.calls++
	c.seen = append(c.seen, append([]uint64(nil), vids...))
	if c.err != nil {
		return nil, c.err
	}
	m := make(map[uint64][]uint64, len(vids))
	for _, v := range vids {
		m[v] = c.adj[v]
	}
	return m, nil
}

func TestExpandRemoteMatchesExpand(t *testing.T) {
	adj := map[uint64][]uint64{
		1: {10, 11},
		2: {11, 12},
		3: nil, // a vertex with no neighbours contributes no rows
		4: {13},
	}
	rows := []uint64{1, 2, 3, 4, 1} // 1 appears twice: two rows, one request

	want := collectPairs(t, NewExpand(
		NewVertexScan("a", rows), &mapSource{out: adj}, "a", "b"))
	got := collectPairs(t, NewExpandRemote(
		NewVertexScan("a", rows), &countingExpander{adj: adj}, "a", "b"))

	if !sameMultiset(want, got) {
		t.Errorf("batched expansion produced %v, Expand produced %v", got, want)
	}
}

// The reason this operator exists: one request for the whole batch, not one
// per vertex, and a repeated vertex asked for once.
func TestExpandRemoteAsksOncePerBatch(t *testing.T) {
	adj := map[uint64][]uint64{1: {10}, 2: {20}, 3: {30}}
	ce := &countingExpander{adj: adj}
	op := NewExpandRemote(NewVertexScan("a", []uint64{1, 2, 3, 1, 2}), ce, "a", "b")
	collectPairs(t, op)

	if ce.calls != 1 {
		t.Errorf("%d requests for one batch of 5 rows; ExpandRemote is not batching", ce.calls)
	}
	if len(ce.seen[0]) != 3 {
		t.Errorf("asked for %v; repeated vertices must be requested once", ce.seen[0])
	}
}

// A batch bigger than the buffer becomes several requests, not one huge one.
func TestExpandRemoteSplitsALongInput(t *testing.T) {
	adj := map[uint64][]uint64{}
	var vids []uint64
	for i := uint64(1); i <= 1200; i++ {
		adj[i] = []uint64{i + 10000}
		vids = append(vids, i)
	}
	ce := &countingExpander{adj: adj}
	op := NewExpandRemote(NewVertexScan("a", vids), ce, "a", "b")
	op.batchRows = 512
	got := collectPairs(t, op)

	if len(got) != 1200 {
		t.Fatalf("got %d rows, want 1200", len(got))
	}
	if ce.calls != 3 { // 512 + 512 + 176
		t.Errorf("%d requests for 1200 rows at 512 per batch, want 3", ce.calls)
	}
}

// A failed batch must surface through Err, never as an exhausted operator.
func TestExpandRemoteReportsAFailedBatch(t *testing.T) {
	ce := &countingExpander{err: errors.New("partition unreachable")}
	op := NewExpandRemote(NewVertexScan("a", []uint64{1, 2}), ce, "a", "b")
	defer op.Close()

	if op.Next() {
		t.Error("a failed batch yielded a row")
	}
	if op.Err() == nil {
		t.Fatal("a failed batch exhausted cleanly; the query would return a short result set")
	}
}

// A binding that is not a vertex is an error, exactly as in Expand.
func TestExpandRemoteRejectsANonVertexBinding(t *testing.T) {
	op := NewExpandRemote(&oneRow{r: Row{"a": Str("not a vertex")}},
		&countingExpander{}, "a", "b")
	defer op.Close()
	if op.Next() || op.Err() == nil {
		t.Fatal("a non-vertex source binding was accepted")
	}
}

// Both directions is the union, deduplicated: a vertex reachable each way
// binds once. Getting this wrong doubles the cardinality of every
// undirected pattern.
func TestExpandRemoteBothIsADeduplicatedUnion(t *testing.T) {
	be := &directedExpander{
		out: map[uint64][]uint64{1: {10, 11}},
		in:  map[uint64][]uint64{1: {11, 12}},
	}
	op := NewExpandRemoteBoth(NewVertexScan("a", []uint64{1}), be, "a", "b")
	got := collectPairs(t, op)
	if len(got) != 3 {
		t.Errorf("undirected expansion produced %d rows, want 3 (10, 11, 12 once each): %v", len(got), got)
	}
}

// The IN direction must ask for the reverse adjacency, not the forward one.
func TestExpandRemoteInAsksForTheReverseDirection(t *testing.T) {
	be := &directedExpander{
		out: map[uint64][]uint64{1: {10}},
		in:  map[uint64][]uint64{1: {99}},
	}
	op := NewExpandRemoteIn(NewVertexScan("a", []uint64{1}), be, "a", "b")
	got := collectPairs(t, op)
	if len(got) != 1 || got[0][1] != 99 {
		t.Errorf("ExpandRemoteIn produced %v, want the in-neighbour 99", got)
	}
}

type directedExpander struct{ out, in map[uint64][]uint64 }

func (d *directedExpander) ExpandBatch(ctx context.Context, vids []uint64, out bool) (map[uint64][]uint64, error) {
	src := d.out
	if !out {
		src = d.in
	}
	m := map[uint64][]uint64{}
	for _, v := range vids {
		m[v] = src[v]
	}
	return m, nil
}

type oneRow struct {
	r    Row
	done bool
}

func (o *oneRow) Next() bool { d := o.done; o.done = true; return !d }
func (o *oneRow) Row() Row   { return o.r }
func (o *oneRow) Err() error { return nil }
func (o *oneRow) Close()     {}

// collect drains an operator into (src, dst) pairs, checking Err — a
// materialising loop that skips Err reads a failure as an empty result.
func collectPairs(t *testing.T, op Operator) [][2]uint64 {
	t.Helper()
	defer op.Close()
	var out [][2]uint64
	for op.Next() {
		r := op.Row()
		s, _ := r["a"].AsVID()
		d, _ := r["b"].AsVID()
		out = append(out, [2]uint64{s, d})
	}
	if err := op.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func sameMultiset(a, b [][2]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	m := map[[2]uint64]int{}
	for _, p := range a {
		m[p]++
	}
	for _, p := range b {
		m[p]--
		if m[p] < 0 {
			return false
		}
	}
	return true
}

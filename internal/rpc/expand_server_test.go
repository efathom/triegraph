package rpc

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"triegraph/internal/index"
)

var errBoom = errors.New("read failed")

// fakeLocal serves fixed adjacency, so the server's behaviour is testable
// without a Badger instance.
type fakeLocal struct {
	adj      map[uint64][]uint64
	labels   []uint64
	counters map[uint16]uint64 // label counts, for PartitionStats
	vertices uint64
	rows     map[string][]byte
	err      error
}

func (f *fakeLocal) PartitionCounters(uint32) (labels, etypes, outSrc, inSrc map[uint16]uint64,
	vertices uint64, err error) {
	if f.err != nil {
		return nil, nil, nil, nil, 0, f.err
	}
	return f.counters, nil, nil, nil, f.vertices, nil
}

// No expansion test exercises metadata, so these are zero-value stubs that
// exist only to satisfy LocalStore.
func (*fakeLocal) Settle(context.Context, uint32, uint64) error { return nil }

func (f *fakeLocal) VertexExists(uint64, uint32, uint64) (bool, error) { return false, nil }
func (f *fakeLocal) VertexProp(uint64, uint32, uint64, uint16) ([]byte, bool, error) {
	return nil, false, nil
}
func (f *fakeLocal) VertexHasLabel(uint64, uint32, uint64, uint16) (bool, error) {
	return false, nil
}

// rows backs RowGet and RowScan: raw rows, read in key order.
func (f *fakeLocal) RowGet(_ uint64, _ uint32, key []byte) ([]byte, bool, error) {
	if f.err != nil {
		return nil, false, f.err
	}
	v, ok := f.rows[string(key)]
	return v, ok, nil
}

func (f *fakeLocal) RowScan(_ uint64, _ uint32, prefix, seek []byte, fn func(k, v []byte) error) error {
	if f.err != nil {
		return f.err
	}
	keys := make([]string, 0, len(f.rows))
	for k := range f.rows {
		if strings.HasPrefix(k, string(prefix)) && k >= string(seek) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := fn([]byte(k), f.rows[k]); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeLocal) LabelVertices(_ uint64, _ uint32, _ uint16) ([]uint64, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.labels, nil
}

func (f *fakeLocal) AdjCursor(_ uint64, _ uint32, vid uint64, _ uint16, _ bool) (index.Cursor, error) {
	if f.err != nil {
		return nil, f.err
	}
	return index.NewSliceCursor(f.adj[vid]), nil
}

func TestExpandBatchReturnsSortedNeighbours(t *testing.T) {
	s := NewExpansionService(&fakeLocal{adj: map[uint64][]uint64{
		1: {5, 7, 9},
		2: {4},
		3: nil,
	}})
	resp, err := s.ExpandBatch(context.Background(), &ExpandBatchRequest{
		Pid: 1, Out: true, Etypes: []uint32{3}, Vids: []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetError() != "" {
		t.Fatalf("batch error: %s", resp.GetError())
	}
	got := map[uint64][]uint64{}
	for _, e := range resp.GetExpansions() {
		got[e.GetVid()] = e.GetNeighbours()
	}
	if len(got[1]) != 3 || got[1][0] != 5 || got[1][2] != 9 {
		t.Errorf("vertex 1 = %v, want [5 7 9]", got[1])
	}
	if len(got[2]) != 1 {
		t.Errorf("vertex 2 = %v, want [4]", got[2])
	}
	// A vertex with no neighbours must still appear. Its absence would be
	// indistinguishable from a dropped response, and the caller would have
	// to guess.
	if _, present := got[3]; !present {
		t.Error("a vertex with no neighbours was omitted from the batch")
	}
}

// A read failure must be reported, never returned as an empty expansion.
func TestExpandBatchReportsAFailureRatherThanEmptiness(t *testing.T) {
	s := NewExpansionService(&fakeLocal{err: errBoom})
	resp, err := s.ExpandBatch(context.Background(), &ExpandBatchRequest{
		Pid: 1, Out: true, Etypes: []uint32{3}, Vids: []uint64{1},
	})
	if err == nil && resp.GetError() == "" {
		t.Fatal("a failed read came back as a clean empty expansion; " +
			"this silently truncates the caller's result set")
	}
}

// limit_per_vertex must say when it cut a list short.
func TestExpandBatchMarksTruncation(t *testing.T) {
	s := NewExpansionService(&fakeLocal{adj: map[uint64][]uint64{1: {1, 2, 3, 4, 5}}})
	resp, err := s.ExpandBatch(context.Background(), &ExpandBatchRequest{
		Pid: 1, Out: true, Etypes: []uint32{3}, Vids: []uint64{1}, LimitPerVertex: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	e := resp.GetExpansions()[0]
	if len(e.GetNeighbours()) != 2 {
		t.Errorf("returned %d neighbours under a limit of 2", len(e.GetNeighbours()))
	}
	if !e.GetTruncated() {
		t.Error("a truncated list is not marked; the caller cannot tell " +
			"'no more' from 'no more that I sent'")
	}
}

// An unconstrained edge type is refused rather than turned into a full scan.
func TestExpandBatchRequiresEdgeTypes(t *testing.T) {
	s := NewExpansionService(&fakeLocal{})
	if _, err := s.ExpandBatch(context.Background(), &ExpandBatchRequest{
		Pid: 1, Out: true, Vids: []uint64{1},
	}); err == nil {
		t.Error("a request with no edge types was accepted")
	}
}

// A hub must not be able to exhaust the server's memory.
func TestExpandBatchCapsAHugeAdjacency(t *testing.T) {
	huge := make([]uint64, MaxNeighboursPerVertex+10)
	for i := range huge {
		huge[i] = uint64(i + 1)
	}
	s := NewExpansionService(&fakeLocal{adj: map[uint64][]uint64{1: huge}})
	resp, err := s.ExpandBatch(context.Background(), &ExpandBatchRequest{
		Pid: 1, Out: true, Etypes: []uint32{3}, Vids: []uint64{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := resp.GetExpansions()[0]
	if len(e.GetNeighbours()) > MaxNeighboursPerVertex {
		t.Errorf("returned %d neighbours, above the %d cap",
			len(e.GetNeighbours()), MaxNeighboursPerVertex)
	}
	if !e.GetTruncated() {
		t.Error("a capped list is not marked truncated")
	}
}

// A scan must report a failure rather than an empty result: an empty scan
// is a valid answer, so a caller that took one would drop every row
// anchored in this partition without a trace.
func TestScanLabelReportsAFailure(t *testing.T) {
	s := NewExpansionService(&fakeLocal{err: errBoom})
	if _, err := s.ScanLabel(context.Background(), &ScanLabelRequest{Pid: 1, Label: 4}); err == nil {
		t.Fatal("a failed scan came back clean")
	}
}

func TestScanLabelRequiresALabel(t *testing.T) {
	s := NewExpansionService(&fakeLocal{})
	if _, err := s.ScanLabel(context.Background(), &ScanLabelRequest{Pid: 1}); err == nil {
		t.Error("an unlabelled scan was accepted")
	}
}

func TestScanLabelReturnsTheVertices(t *testing.T) {
	s := NewExpansionService(&fakeLocal{labels: []uint64{3, 9, 27}})
	resp, err := s.ScanLabel(context.Background(), &ScanLabelRequest{Pid: 1, Label: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetVids()) != 3 || resp.GetVids()[2] != 27 {
		t.Errorf("scan returned %v, want [3 9 27]", resp.GetVids())
	}
}

// Counters cross the wire as counts, and a failure to read them must NOT
// arrive as zeros. An unreadable partition reported as empty is the cheapest
// thing in the cluster to anchor a query on, so the planner would choose it
// every time.
func TestPartitionStatsCarriesCountsAndDistinguishesFailure(t *testing.T) {
	s := NewExpansionService(&fakeLocal{
		counters: map[uint16]uint64{7: 42}, vertices: 99,
	})
	resp, err := s.PartitionStats(context.Background(), &PartitionStatsRequest{Pid: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetError() != "" {
		t.Fatalf("PartitionStats reported %q", resp.GetError())
	}
	if got := resp.GetLabelCounts()[7]; got != 42 {
		t.Errorf("label 7 count = %d, want 42", got)
	}
	if resp.GetVertices() != 99 {
		t.Errorf("vertices = %d, want 99", resp.GetVertices())
	}

	failing := NewExpansionService(&fakeLocal{err: errors.New("disk is gone")})
	resp, err = failing.PartitionStats(context.Background(), &PartitionStatsRequest{Pid: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetError() == "" {
		t.Fatal("a partition that could not be read reported as an empty one")
	}
}

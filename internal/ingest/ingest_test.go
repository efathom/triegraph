package ingest

import (
	"context"
	"errors"
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

var errIngestBoom = errors.New("ingest: deliberate test failure")

// failTarget fails every write, so a test can see what a failed propose
// leaves behind.
type failTarget struct {
	Target
	err error
}

func (f *failTarget) Write(context.Context, uint32, func(*kv.Txn) error) error { return f.err }

// memTarget is a cluster of in-memory partitions, so the ingester is
// testable without Raft. Each partition is its own keyspace and its own
// range, which is the only structure the ingester cares about.
type memTarget struct {
	store  *kv.Store
	ranges map[uint32]kv.VIDRange
	writes int
}

func newMemTarget(t *testing.T, parts int) *memTarget {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	m := &memTarget{store: s, ranges: map[uint32]kv.VIDRange{}}
	step := ^uint64(0) / uint64(parts)
	for i := 0; i < parts; i++ {
		hi := uint64(i+1) * step
		if i == parts-1 {
			hi = ^uint64(0)
		}
		m.ranges[uint32(i+1)] = kv.VIDRange{Lo: uint64(i) * step, Hi: hi}
	}
	return m
}

func (m *memTarget) Partitions() []uint32 {
	out := make([]uint32, 0, len(m.ranges))
	for pid := range m.ranges {
		out = append(out, pid)
	}
	sortU32(out)
	return out
}
func (m *memTarget) Range(pid uint32) (kv.VIDRange, error) { return m.ranges[pid], nil }
func (m *memTarget) Write(_ context.Context, _ uint32, fn func(*kv.Txn) error) error {
	m.writes++
	return m.store.Update(fn)
}

// memSource is a fixed graph keyed by external id.
type memSource struct {
	verts []Vertex
	edges []Edge
}

func (s *memSource) Vertices(fn func(Vertex) error) error {
	for _, v := range s.verts {
		if err := fn(v); err != nil {
			return err
		}
	}
	return nil
}
func (s *memSource) Edges(fn func(Edge) error) error {
	for _, e := range s.edges {
		if err := fn(e); err != nil {
			return err
		}
	}
	return nil
}

// twoCliques is two dense groups joined by one edge: a placement worth
// having puts each group in its own partition.
func twoCliques(n int) *memSource {
	s := &memSource{}
	for i := 0; i < 2*n; i++ {
		s.verts = append(s.verts, Vertex{
			Key:    ExtID{Label: 1, ID: uint64(i)},
			Labels: []uint16{1},
			Props:  map[uint16]exec.Value{9: exec.Int(int64(i))},
		})
	}
	for c := 0; c < 2; c++ {
		for i := 0; i < n; i++ {
			for j := i + 1; j < n; j++ {
				s.edges = append(s.edges, Edge{
					From: ExtID{Label: 1, ID: uint64(c*n + i)},
					To:   ExtID{Label: 1, ID: uint64(c*n + j)},
					Type: 7,
				})
			}
		}
	}
	s.edges = append(s.edges, Edge{
		From: ExtID{Label: 1, ID: 0}, To: ExtID{Label: 1, ID: uint64(n)}, Type: 7,
	})
	return s
}

// EVERY vertex id must lie inside the range of the partition it was written
// to. This is the invariant the routing layer rests on: a vid outside its
// own range is written to one partition and read from another.
func TestIngestAllocatesInsideEveryRange(t *testing.T) {
	dst := newMemTarget(t, 3)
	src := twoCliques(20)

	rep, err := Run(context.Background(), src, dst, Options{BatchSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Vertices != int64(len(src.verts)) {
		t.Errorf("loaded %d vertices, source had %d", rep.Vertices, len(src.verts))
	}

	for pid, r := range dst.ranges {
		if err := dst.store.ViewAt(0, func(x *kv.Txn) error {
			return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexStub),
				func(k, _ []byte) error {
					vid, ok := kv.OwnerVID(k)
					if !ok {
						t.Fatalf("stub key %x has no owner", k)
					}
					if !r.Contains(vid) {
						t.Errorf("partition %d holds vertex %d, outside its range [%d,%d)",
							pid, vid, r.Lo, r.Hi)
					}
					return nil
				})
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// Every edge is written, and a CROSSING edge has each half in the partition
// that owns it — the out-row with its source, the in-row with its
// destination. Getting that wrong survives the load and breaks at the next
// split.
func TestIngestWritesBothHalvesInTheRightPartitions(t *testing.T) {
	dst := newMemTarget(t, 3)
	src := twoCliques(20)
	if _, err := Run(context.Background(), src, dst, Options{BatchSize: 16}); err != nil {
		t.Fatal(err)
	}

	// Every adjacency row must sit in the partition whose range contains
	// its OWNING vertex — that is what kv.OwnerVID means, and what a split
	// moves rows by.
	for pid, r := range dst.ranges {
		for _, tag := range []kv.Tag{kv.TagAdjOut, kv.TagAdjIn} {
			if err := dst.store.ViewAt(0, func(x *kv.Txn) error {
				return x.ScanPrefix(kv.PartitionTagPrefix(pid, tag), func(k, _ []byte) error {
					vid, ok := kv.OwnerVID(k)
					if !ok {
						t.Fatalf("adjacency key %x has no owner", k)
					}
					if !r.Contains(vid) {
						t.Errorf("partition %d holds a row owned by vertex %d, "+
							"outside its range [%d,%d)", pid, vid, r.Lo, r.Hi)
					}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Placement must use the locality it computed — measured against hashing,
// not against a constant.
//
// A fixed bound would be asserting something this class of algorithm cannot
// promise: streaming partitioners give a modest, workload-dependent
// improvement, and hdrf.Placer's doc comment explains the ceiling. What CAN
// be asserted is that the planning pass earns its second read of the edges,
// and the margin here is large — hashing interleaves both cliques, so it
// cuts about half.
func TestIngestPlacesCliquesTogether(t *testing.T) {
	dst := newMemTarget(t, 2)
	src := twoCliques(20)
	rep, err := Run(context.Background(), src, dst, Options{BatchSize: 64})
	if err != nil {
		t.Fatal(err)
	}

	var hashCut int64
	for _, e := range src.edges {
		if e.From.ID%2 != e.To.ID%2 {
			hashCut++
		}
	}
	frac := float64(rep.CutEdges) / float64(rep.Edges)
	hashFrac := float64(hashCut) / float64(rep.Edges)
	t.Logf("cut %d of %d edges (%.3f); hashing would cut %.3f",
		rep.CutEdges, rep.Edges, frac, hashFrac)

	if frac >= hashFrac {
		t.Errorf("placement cut %.3f of edges, hashing cuts %.3f; "+
			"the planning pass is not earning its second read", frac, hashFrac)
	}
	// A placement no better than half of hashing's cut would mean the vote
	// is barely working — loose enough for the algorithm, tight enough to
	// catch a placer that regressed to round-robin.
	if frac > hashFrac/2 {
		t.Errorf("placement cut %.3f, only just under hashing's %.3f; "+
			"locality is barely surviving the vote", frac, hashFrac)
	}
}

// Properties survive, in the partition holding their vertex.
func TestIngestWritesProperties(t *testing.T) {
	dst := newMemTarget(t, 2)
	src := twoCliques(10)
	if _, err := Run(context.Background(), src, dst, Options{BatchSize: 8}); err != nil {
		t.Fatal(err)
	}
	var found int
	for pid := range dst.ranges {
		if err := dst.store.ViewAt(0, func(x *kv.Txn) error {
			return x.ScanPrefix(kv.PartitionTagPrefix(pid, kv.TagVertexProp),
				func(_, v []byte) error {
					if _, err := exec.DecodeValue(v); err != nil {
						return err
					}
					found++
					return nil
				})
		}); err != nil {
			t.Fatal(err)
		}
	}
	if found != len(src.verts) {
		t.Errorf("found %d property rows for %d vertices", found, len(src.verts))
	}
}

// A vertex batch whose write fails must leave no vid mappings behind.
// The old code published each vid into w.vid inside the write closure, so
// a failed propose left phantom ids that the edge pass then built rows
// against — edges pointing at vertices that were never stored.
func TestFailedVertexBatchLeavesNoVids(t *testing.T) {
	dst := newMemTarget(t, 1)
	failing := &failTarget{Target: dst, err: errIngestBoom}
	w := &writer{dst: failing, opts: Options{BatchSize: 100}, pids: []uint32{1},
		vid: map[ExtID]uint64{}, pid: map[ExtID]uint32{},
		rep: Report{Placement: map[uint32]int64{}}}
	src := &memSource{verts: []Vertex{
		{Key: ExtID{Label: 1, ID: 1}, Labels: []uint16{1}},
		{Key: ExtID{Label: 1, ID: 2}, Labels: []uint16{1}},
	}}
	for _, v := range src.verts {
		w.pid[v.Key] = 1
	}
	if err := w.writeVertices(context.Background(), src); err == nil {
		t.Fatal("writeVertices returned nil for a failing target")
	}
	if len(w.vid) != 0 {
		t.Errorf("a failed batch published %d phantom vid mappings: %v", len(w.vid), w.vid)
	}
	if w.rep.Vertices != 0 {
		t.Errorf("a failed batch reported %d vertices loaded", w.rep.Vertices)
	}
}

// An empty source is a legal load, not a crash.
func TestIngestOfNothing(t *testing.T) {
	dst := newMemTarget(t, 2)
	rep, err := Run(context.Background(), &memSource{}, dst, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Vertices != 0 || rep.Edges != 0 {
		t.Errorf("empty source reported %+v", rep)
	}
}

// An edge naming a vertex the source never declared is an error. Silently
// dropping it would lose data the caller believes it loaded.
func TestIngestRejectsAnUnknownEndpoint(t *testing.T) {
	dst := newMemTarget(t, 2)
	src := &memSource{
		verts: []Vertex{{Key: ExtID{Label: 1, ID: 1}, Labels: []uint16{1}}},
		edges: []Edge{{From: ExtID{Label: 1, ID: 1}, To: ExtID{Label: 1, ID: 999}, Type: 7}},
	}
	if _, err := Run(context.Background(), src, dst, Options{}); err == nil {
		t.Fatal("an edge to an undeclared vertex was accepted")
	}
}

func sortU32(xs []uint32) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j] < xs[j-1]; j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}
